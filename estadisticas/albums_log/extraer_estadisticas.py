#!/usr/bin/env python3
"""
Genre Enricher
Reads albums already synced into music_stats.db by cal_to_estadisticas.py
(release_date/listened_date come from Radicale there) and fills in genre_id
via MusicBrainz/Last.fm for whichever ones don't have one yet, then exports
data.json for the dashboard.

Usage:
    pip install requests
    python extraer_estadisticas.py               # fetch genres + export
    python extraer_estadisticas.py --export-only  # just export, no API calls
"""
import argparse
import sqlite3
import json
import time
import re
import os
from datetime import datetime
from typing import Optional
from dotenv import load_dotenv
import requests

load_dotenv()

# ─────────────────────────────────────────────
#  CONFIGURATION — edit these values
# ─────────────────────────────────────────────
DB_PATH           = "music_stats.db"
JSON_PATH         = "data.json"  # nombre que de verdad fetchea la web (antes "stats.json", nunca lo leía nadie)

MUSICBRAINZ_UA    = "MusicCalendarExtractor/1.0 (your@email.com)"
MB_RATE_LIMIT     = 1.1   # seconds between MusicBrainz requests

# Last.fm (fuente de listened_date vía scrobbles) nace en 2007 -- un álbum
# lanzado antes de esa fecha no pudo tener un scrobble real cerca de su
# lanzamiento, así que days_release_to_listened para esos discos no mide
# "cuánto tardé en escucharlo" sino "cuánto hace que existe Last.fm", lo
# que descuadra las medias/gráficas (Lanz→Escucha por artista/género,
# scatter). Se excluyen del dashboard -- los de release_date desconocida
# (NULL) se mantienen, no se sabe si son de antes o de después.
LASTFM_LAUNCH_DATE = "2007-01-01"

# Historial completo de scrobbles (no solo los álbumes trackeados en
# music_stats.db) -- usado para "monthly_old_vs_new" en export_json(),
# cruzado con el año de lanzamiento que cachea enrich_scrobble_years.py
# en scrobble_album_years. Mismo archivo/patrón que ya usa
# cal_to_estadisticas.py.
LASTFM_DB         = os.getenv("LASTFM_DB", "lastfm_stats.db")

LASTFM_API_KEY    = os.getenv("LASTFM_API_KEY")

# Tags that are release types or too generic to be useful as genres
GENRE_BLACKLIST = {
    "album", "single", "ep", "live", "compilation", "soundtrack",
    "electronic",  # too broad — Last.fm will give something more specific
    "pop", "rock",  # only block if you prefer MB sub-genres; remove if you want these
}

# ─────────────────────────────────────────────
#  DATABASE SETUP
# ─────────────────────────────────────────────

SCHEMA = """
CREATE TABLE IF NOT EXISTS artists (
    artist_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    name            TEXT NOT NULL,
    name_normalized TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS genres (
    genre_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    name            TEXT NOT NULL,
    name_normalized TEXT NOT NULL UNIQUE
);

-- Which genres are associated with each artist (many-to-many)
CREATE TABLE IF NOT EXISTS artist_genres (
    artist_id   INTEGER NOT NULL REFERENCES artists(artist_id),
    genre_id    INTEGER NOT NULL REFERENCES genres(genre_id),
    PRIMARY KEY (artist_id, genre_id)
);

CREATE TABLE IF NOT EXISTS albums (
    album_id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    artist_id                 INTEGER NOT NULL REFERENCES artists(artist_id),
    genre_id                  INTEGER REFERENCES genres(genre_id),
    name                      TEXT NOT NULL,
    name_normalized           TEXT NOT NULL,
    release_date              TEXT,
    listened_date             TEXT,
    days_release_to_listened  INTEGER,
    UNIQUE(artist_id, name_normalized)
);

-- Rellenada por enrich_scrobble_years.py (script aparte, universo mucho
-- más grande que `albums` de arriba -- todo lo escuchado, no solo lo
-- trackeado vía Radicale). Declarada también aquí para que export_json()
-- no falle si este script corre antes de que enrich_scrobble_years.py
-- haya creado la tabla por primera vez.
CREATE TABLE IF NOT EXISTS scrobble_album_years (
    lastfm_album_id  INTEGER PRIMARY KEY,
    artist           TEXT NOT NULL,
    album            TEXT NOT NULL,
    release_year     INTEGER,
    fetched_at       TEXT NOT NULL
);
"""

def _normalize(s: str) -> str:
    """
    Lowercase + collapse whitespace + strip accents for dedup comparisons.
    This avoids creating duplicate rows when the same album appears with
    slightly different accent encoding in CalDAV vs the CSV.
    """
    import unicodedata
    s = re.sub(r'\s+', ' ', s.strip().lower())
    # Decompose accented chars (e.g. é → e + combining accent) then drop combining marks
    s = unicodedata.normalize('NFD', s)
    s = ''.join(c for c in s if unicodedata.category(c) != 'Mn')
    return s


def init_db(conn: sqlite3.Connection):
    conn.executescript(SCHEMA)
    # Migración aditiva sobre DBs ya desplegadas -- CREATE TABLE IF NOT EXISTS
    # no toca una tabla existente. Las columnas de compra/tienda de versiones
    # anteriores (purchase_date, purchase_date_estimated,
    # days_release_to_purchase, days_purchase_to_listened) se dejan huérfanas
    # en vez de borrarlas: DROP COLUMN es más arriesgado que no tocarlas.
    cols = {row[1] for row in conn.execute("PRAGMA table_info(albums)")}
    if "days_release_to_listened" not in cols:
        conn.execute(
            "ALTER TABLE albums ADD COLUMN days_release_to_listened INTEGER"
        )
        conn.execute(
            "UPDATE albums SET days_release_to_listened = "
            "CAST(julianday(listened_date) - julianday(release_date) AS INTEGER) "
            "WHERE release_date IS NOT NULL AND listened_date IS NOT NULL"
        )
    conn.commit()


# ─────────────────────────────────────────────
#  NORMALIZED LOOKUP / INSERT HELPERS
# ─────────────────────────────────────────────

def get_or_create_artist(conn: sqlite3.Connection, name: str) -> int:
    """Return artist_id, creating the artist row if it doesn't exist."""
    key = _normalize(name)
    row = conn.execute(
        "SELECT artist_id FROM artists WHERE name_normalized = ?", (key,)
    ).fetchone()
    if row:
        return row[0]
    cur = conn.execute(
        "INSERT INTO artists (name, name_normalized) VALUES (?, ?)", (name, key)
    )
    return cur.lastrowid


def get_or_create_genre(conn: sqlite3.Connection, name: str) -> int:
    """Return genre_id, creating the genre row if it doesn't exist."""
    key = _normalize(name)
    row = conn.execute(
        "SELECT genre_id FROM genres WHERE name_normalized = ?", (key,)
    ).fetchone()
    if row:
        return row[0]
    cur = conn.execute(
        "INSERT INTO genres (name, name_normalized) VALUES (?, ?)", (name, key)
    )
    return cur.lastrowid


def link_artist_genre(conn: sqlite3.Connection, artist_id: int, genre_id: int):
    """Associate an artist with a genre (idempotent)."""
    conn.execute(
        "INSERT OR IGNORE INTO artist_genres (artist_id, genre_id) VALUES (?, ?)",
        (artist_id, genre_id)
    )

# ─────────────────────────────────────────────
#  MUSICBRAINZ GENRE LOOKUP
# ─────────────────────────────────────────────

_mb_cache = {}

def _is_blacklisted(genre: Optional[str]) -> bool:
    """Return True if the genre value should be discarded."""
    if not genre:
        return True
    return genre.lower().strip() in GENRE_BLACKLIST


# Fallos de red esperables (MusicBrainz devuelve 503 o corta la conexión
# cuando va cargado; el proxy de Last.fm a veces tarda más de 15 s). Se
# reintentan y, si siguen, se cuentan en _red_fallos y se describen sin
# copiar el texto de la excepción: ofelia-avisos marca ⚠️ cualquier línea
# con «error», y estos fallos por álbum no lo son (el álbum se queda sin
# género y se reintenta la semana siguiente). Al final, si TODAS las
# búsquedas de un servicio fallaron, sí se imprime un ERROR.
_RED_REINTENTOS = 2          # reintentos tras el primer intento
_RED_ESPERA = 5.0            # segundos antes de cada reintento (x intento)
_red_fallos = {"MusicBrainz": 0, "Last.fm": 0}
_red_consultas = {"MusicBrainz": 0, "Last.fm": 0}


def _fallo_red(e: Exception) -> Optional[str]:
    """Descripción corta (sin la palabra «error») si `e` es un fallo de red
    pasajero; None si es otra cosa, que sí debe verse tal cual."""
    if isinstance(e, requests.exceptions.Timeout):
        return "sin respuesta (timeout)"
    if isinstance(e, requests.exceptions.ConnectionError):
        return "conexión cortada"
    if isinstance(e, requests.exceptions.HTTPError) and e.response is not None \
            and (e.response.status_code >= 500 or e.response.status_code == 429):
        return f"HTTP {e.response.status_code}"
    return None


def _get_con_reintentos(servicio: str, url: str, solo_5xx: bool = False,
                        **kwargs) -> requests.Response:
    """requests.get + raise_for_status, reintentando los fallos de red
    pasajeros. Si se agotan los reintentos, relanza la última excepción.
    Con solo_5xx, los 4xx se devuelven sin lanzar (Last.fm manda el motivo
    en el JSON)."""
    _red_consultas[servicio] += 1
    for intento in range(_RED_REINTENTOS + 1):
        try:
            r = requests.get(url, **kwargs)
            if not solo_5xx or r.status_code >= 500 or r.status_code == 429:
                r.raise_for_status()
            return r
        except requests.exceptions.RequestException as e:
            if _fallo_red(e) is None or intento == _RED_REINTENTOS:
                raise
            time.sleep(_RED_ESPERA * (intento + 1))


def _lastfm_get(params: dict) -> Optional[dict]:
    """
    Make a Last.fm API request.
    IMPORTANT: Last.fm always returns HTTP 200, even for errors.
    We must check for the 'error' key in the JSON body instead.
    Returns the parsed JSON dict, or None if there was an API/network error.
    """
    base_params = {
        "api_key": LASTFM_API_KEY,
        "format":  "json",
        "autocorrect": "1",   # string "1", not int, to be safe
    }
    base_params.update(params)
    r = _get_con_reintentos(
        "Last.fm",
        solo_5xx=True,
        url=os.environ.get("LASTFM_API_URL", "http://192.168.1.133:8770/2.0/"),
        params=base_params,
        timeout=15,
    )
    try:
        data = r.json()
    except Exception as e:
        print(f"    ⚠ Last.fm JSON parse error: {e} — body: {r.text[:200]}")
        return None
    if not isinstance(data, dict):
        print(f"    ⚠ Last.fm returned unexpected type {type(data)}: {str(data)[:200]}")
        return None
    if "error" in data:
        code = data.get("error")
        msg  = data.get("message", "")
        if code == 6:
            # 6 = «Album/Artist not found»: no es un fallo, solo que Last.fm
            # no conoce ese álbum o artista.
            print(f"    · Last.fm no lo conoce: {msg}")
        else:
            print(f"    ⚠ Last.fm API error {code}: {msg}")
        return None
    return data


def _normalize_tags(raw) -> list[str]:
    """
    Last.fm is inconsistent about tag shape depending on the number of results:
      - 0 tags → {}  or  []  or absent key
      - 1 tag  → {"name": "...", "url": "..."}   (dict, not list)
                 OR just "string"                 (rare, seen with classical)
      - N tags → [{"name": "...", ...}, ...]      (list of dicts)
    Returns a flat list of tag name strings.
    """
    if not raw:
        return []
    if isinstance(raw, str):
        return [raw]
    if isinstance(raw, dict):
        name = raw.get("name", "")
        return [name] if name else []
    # list — each item may itself be a dict or string
    names = []
    for item in raw:
        if isinstance(item, str):
            names.append(item)
        elif isinstance(item, dict):
            n = item.get("name", "")
            if n:
                names.append(n)
    return names


def _get_genre_lastfm(artist: str, album: str) -> Optional[str]:
    """
    Query Last.fm for genre tags, skipping blacklisted ones.
    Strategy:
      1. album.getInfo  → toptags of the specific album
      2. artist.getTopTags → if album tags are all blacklisted or absent
    Requires LASTFM_API_KEY to be set.
    """
    if not LASTFM_API_KEY or LASTFM_API_KEY == "TU_API_KEY_LASTFM":
        return None

    try:
        # 1. Album tags
        time.sleep(0.25)
        data = _lastfm_get({"method": "album.getInfo", "artist": artist, "album": album})
        if data:
            album_obj = data.get("album")
            if isinstance(album_obj, dict):
                tags_obj = album_obj.get("tags")
                if isinstance(tags_obj, dict):
                    raw = tags_obj.get("tag", [])
                elif isinstance(tags_obj, list):
                    raw = tags_obj
                else:
                    raw = []
                for name in _normalize_tags(raw):
                    if name.strip() and not _is_blacklisted(name.strip()):
                        return name.strip().title()

        # 2. Artist top tags fallback
        time.sleep(0.25)
        data2 = _lastfm_get({"method": "artist.getTopTags", "artist": artist})
        if data2:
            toptags_obj = data2.get("toptags")
            if isinstance(toptags_obj, dict):
                raw2 = toptags_obj.get("tag", [])
            elif isinstance(toptags_obj, list):
                raw2 = toptags_obj
            else:
                raw2 = []
            for name in _normalize_tags(raw2):
                if name.strip() and not _is_blacklisted(name.strip()):
                    return name.strip().title()

    except Exception as e:
        motivo = _fallo_red(e)
        if motivo:
            _red_fallos["Last.fm"] += 1
            print(f"    ⚠ Last.fm {motivo} para {artist} / {album}")
        else:
            print(f"    ⚠ Last.fm error for {artist} / {album}: {e}")

    return None


def get_genre_from_musicbrainz(artist: str, album: str) -> Optional[str]:
    """
    1. Query MusicBrainz for tags.
    2. Skip blacklisted values.
    3. If result is blacklisted (or absent), fall back to Last.fm.
    """
    key = (artist.lower(), album.lower())
    if key in _mb_cache:
        return _mb_cache[key]

    time.sleep(MB_RATE_LIMIT)

    genre = None
    try:
        headers = {"User-Agent": MUSICBRAINZ_UA}
        r = _get_con_reintentos(
            "MusicBrainz",
            "https://musicbrainz.org/ws/2/release-group",
            params={"query": f'release:"{album}" AND artist:"{artist}"', "fmt": "json", "limit": 5},
            headers=headers, timeout=15,
        )
        rgs = r.json().get("release-groups", [])

        if rgs:
            rg_id = rgs[0].get("id")
            time.sleep(MB_RATE_LIMIT)
            r2 = _get_con_reintentos(
                "MusicBrainz",
                f"https://musicbrainz.org/ws/2/release-group/{rg_id}",
                params={"inc": "tags", "fmt": "json"},
                headers=headers, timeout=15,
            )
            rg_data = r2.json()

            tags = rg_data.get("tags", [])
            tags_sorted = sorted(tags, key=lambda t: t.get("count", 0), reverse=True)

            # Pick first non-blacklisted tag
            for tag in tags_sorted:
                candidate = tag.get("name", "").strip()
                if not _is_blacklisted(candidate):
                    genre = candidate.title()
                    break

            # If no good tag, check primary-type (but skip release-type values)
            if not genre:
                ptype = rgs[0].get("primary-type", "")
                if ptype and not _is_blacklisted(ptype):
                    genre = ptype.title()

    except Exception as e:
        motivo = _fallo_red(e)
        if motivo:
            _red_fallos["MusicBrainz"] += 1
            print(f"  ⚠ MusicBrainz {motivo} para {artist} / {album}")
        else:
            print(f"  ⚠ MusicBrainz error for {artist} / {album}: {e}")

    # Fallback to Last.fm if MB gave nothing useful
    if not genre:
        print(f"    ↳ MB gave no usable genre, trying Last.fm…")
        genre = _get_genre_lastfm(artist, album)

    source = "MB" if genre and not _is_blacklisted(genre) else "Last.fm" if genre else "—"
    print(f"    🎵 {artist} — {album}: {genre or '(sin género)'} [{source}]")

    _mb_cache[key] = genre
    return genre

# ─────────────────────────────────────────────
#  ESTADÍSTICAS POR MES
# ─────────────────────────────────────────────

def compute_monthly_promptness(conn: sqlite3.Connection) -> list[dict]:
    """Media de days_release_to_listened agrupada por mes de escucha --
    en qué épocas se escuchaba lo nuevo rápido vs se acumulaba sin
    escuchar. Mismo corte de LASTFM_LAUNCH_DATE que el resto del
    dashboard, y se descartan cadenas negativas (dato roto, ver
    _sanitize_chain en cal_to_estadisticas.py)."""
    rows = conn.execute("""
        SELECT strftime('%Y-%m', listened_date) AS month,
               AVG(days_release_to_listened)     AS avg_days,
               COUNT(*)                          AS n
        FROM   albums
        WHERE  listened_date IS NOT NULL
           AND days_release_to_listened >= 0
           AND (release_date IS NULL OR release_date >= ?)
        GROUP  BY month
        ORDER  BY month
    """, (LASTFM_LAUNCH_DATE,)).fetchall()
    return [{"month": m, "avg_days": round(d, 1), "n": n} for m, d, n in rows]


def compute_monthly_old_vs_new(lastfm_db_path: str, music_conn: sqlite3.Connection) -> list[dict]:
    """Por mes de escucha (todo el historial de scrobbles, no solo lo
    trackeado en `albums`): edad media del álbum escuchado
    (año del scrobble - año de lanzamiento, vía scrobble_album_years,
    rellenada aparte por enrich_scrobble_years.py) y qué % eran
    lanzamientos "recientes" (<=2 años). coverage_pct indica qué
    proporción de los scrobbles de ese mes ya tienen año conocido --
    el backfill es incremental, así que puede ser bajo al principio en
    los meses con menos cobertura todavía."""
    if not os.path.exists(lastfm_db_path):
        return []

    years = {
        row[0]: row[1]
        for row in music_conn.execute(
            "SELECT lastfm_album_id, release_year FROM scrobble_album_years WHERE release_year IS NOT NULL"
        )
    }
    if not years:
        return []

    lastfm_conn = sqlite3.connect(f"file:{lastfm_db_path}?mode=ro&immutable=1", uri=True)
    try:
        scrobbles = lastfm_conn.execute(
            "SELECT album_id, ts_iso FROM scrobbles WHERE album_id IS NOT NULL"
        ).fetchall()
    finally:
        lastfm_conn.close()

    buckets: dict[str, dict] = {}
    for album_id, ts_iso in scrobbles:
        try:
            listened_dt = datetime.fromisoformat(ts_iso)
        except Exception:
            continue
        month = listened_dt.strftime("%Y-%m")
        b = buckets.setdefault(month, {"total": 0, "covered": 0, "ages": [], "recent": 0})
        b["total"] += 1

        release_year = years.get(album_id)
        if release_year is None:
            continue
        age = listened_dt.year - release_year
        if age < 0:
            continue  # dato de MusicBrainz sospechoso, mismo criterio que _sanitize_chain
        b["covered"] += 1
        b["ages"].append(age)
        if age <= 2:
            b["recent"] += 1

    result = []
    for month in sorted(buckets):
        b = buckets[month]
        if not b["covered"]:
            result.append({"month": month, "avg_age": None, "pct_recent": None,
                            "coverage_pct": 0.0, "total_scrobbles": b["total"]})
            continue
        result.append({
            "month": month,
            "avg_age": round(sum(b["ages"]) / len(b["ages"]), 1),
            "pct_recent": round(100 * b["recent"] / b["covered"], 1),
            "coverage_pct": round(100 * b["covered"] / b["total"], 1),
            "total_scrobbles": b["total"],
        })
    return result


# ─────────────────────────────────────────────
#  JSON EXPORT
# ─────────────────────────────────────────────

def export_json(conn: sqlite3.Connection, path: str):
    """
    Export a denormalized view for the dashboard.
    Joins artists + genres so the HTML only needs data.json.
    """
    cur = conn.execute("""
        SELECT
            al.album_id,
            ar.artist_id,
            ar.name                       AS artist,
            al.name                       AS album,
            g.name                        AS genre,
            al.release_date,
            al.listened_date,
            al.days_release_to_listened
        FROM   albums  al
        JOIN   artists ar ON ar.artist_id = al.artist_id
        LEFT   JOIN genres  g  ON g.genre_id  = al.genre_id
        WHERE  al.release_date IS NULL OR al.release_date >= ?
        ORDER  BY al.release_date DESC NULLS LAST
    """, (LASTFM_LAUNCH_DATE,))
    cols = [d[0] for d in cur.description]
    albums = [dict(zip(cols, row)) for row in cur.fetchall()]

    # Also export artists + genre lists for potential future use
    artists_cur = conn.execute("""
        SELECT ar.artist_id, ar.name,
               GROUP_CONCAT(g.name, ', ') AS genres
        FROM   artists ar
        LEFT JOIN artist_genres ag ON ag.artist_id = ar.artist_id
        LEFT JOIN genres g         ON g.genre_id   = ag.genre_id
        GROUP BY ar.artist_id
        ORDER BY ar.name
    """)
    artists = [dict(zip([d[0] for d in artists_cur.description], row))
               for row in artists_cur.fetchall()]

    genres_cur = conn.execute("""
        SELECT g.genre_id, g.name,
               GROUP_CONCAT(ar.name, ', ') AS artists
        FROM   genres g
        LEFT JOIN artist_genres ag ON ag.genre_id  = g.genre_id
        LEFT JOIN artists ar       ON ar.artist_id = ag.artist_id
        GROUP BY g.genre_id
        ORDER BY g.name
    """)
    genres = [dict(zip([d[0] for d in genres_cur.description], row))
              for row in genres_cur.fetchall()]

    monthly_promptness = compute_monthly_promptness(conn)
    monthly_old_vs_new = compute_monthly_old_vs_new(LASTFM_DB, conn)

    with open(path, "w", encoding="utf-8") as f:
        json.dump({
            "albums":              albums,
            "artists":             artists,
            "genres":              genres,
            "monthly_promptness":  monthly_promptness,
            "monthly_old_vs_new":  monthly_old_vs_new,
            "generated_at":        datetime.now().isoformat(),
        }, f, ensure_ascii=False, indent=2)

    print(f"  Exported {len(albums)} albums · {len(artists)} artists · {len(genres)} genres · "
          f"{len(monthly_promptness)} meses (rapidez) · {len(monthly_old_vs_new)} meses (antiguo/actual) → {path}")


# ─────────────────────────────────────────────
#  MAIN
# ─────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="Extrae datos del calendario a music_stats.db y exporta data.json para la web."
    )
    parser.add_argument(
        "--export-only", action="store_true",
        help="No vuelve a consultar CalDAV/MusicBrainz: solo exporta data.json desde "
             "music_stats.db tal como está (usado por el orquestador, tras "
             "cal_to_estadisticas.py que ya dejó la DB al día)."
    )
    args = parser.parse_args()

    print("🎵 Music Calendar Extractor")
    print("=" * 40)

    print(f"\n💾 Abriendo {DB_PATH}...")
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA foreign_keys = ON")
    init_db(conn)

    if args.export_only:
        print(f"\n📤 Exportando {JSON_PATH}...")
        export_json(conn, JSON_PATH)
        conn.close()
        print("\n✅ ¡Listo!")
        return

    # Álbumes sin género: cal_to_estadisticas.py ya dejó release_date/
    # listened_date al día vía Radicale, así que aquí no hace falta volver a
    # tocar CalDAV -- solo enriquecer género para lo que aún no lo tenga.
    rows = conn.execute("""
        SELECT al.album_id, ar.artist_id, ar.name AS artist, al.name AS album
        FROM   albums al
        JOIN   artists ar ON ar.artist_id = al.artist_id
        WHERE  al.genre_id IS NULL
    """).fetchall()
    print(f"\n🌐 Buscando género para {len(rows)} álbum(es) sin género...")

    stats = {"found": 0, "not_found": 0}
    for album_id, artist_id, artist, album in rows:
        genre = get_genre_from_musicbrainz(artist, album)
        if not genre:
            stats["not_found"] += 1
            continue
        genre_id = get_or_create_genre(conn, genre)
        link_artist_genre(conn, artist_id, genre_id)
        conn.execute("UPDATE albums SET genre_id = ? WHERE album_id = ?", (genre_id, album_id))
        conn.commit()
        stats["found"] += 1

    print(f"  Con género: {stats['found']}  |  Sin género: {stats['not_found']}")
    for servicio in ("MusicBrainz", "Last.fm"):
        fallos, total = _red_fallos[servicio], _red_consultas[servicio]
        if not fallos:
            continue
        print(f"  {servicio}: {fallos} búsqueda(s) sin respuesta tras reintentar "
              f"(de {total} consultas); se reintentan la próxima semana")
        # Si fallaron todas (y no son un par sueltas), el servicio está caído
        # o inaccesible: eso sí debe avisar.
        if fallos >= 3 and fallos >= total:
            print(f"  ERROR: {servicio} no respondió en ninguna búsqueda")

    # JSON export for dashboard
    print(f"\n📤 Exporting {JSON_PATH}...")
    export_json(conn, JSON_PATH)
    conn.close()

    print("\n✅ Done! Open estadisticas.html in your browser.")

if __name__ == "__main__":
    main()
