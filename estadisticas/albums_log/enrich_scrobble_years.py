#!/usr/bin/env python3
"""
Rellena scrobble_album_years (en music_stats.db) con el año de
lanzamiento de los álbumes que aparecen en el historial de scrobbles de
Last.fm (lastfm_stats.db) -- no solo los ~745 álbumes ya trackeados vía
Radicale en music_stats.db, sino TODO lo que se ha escuchado alguna vez
(12712 álbumes distintos en producción). Alimenta la gráfica "música
antigua vs actual por mes" del dashboard (ver export_json() en
extraer_estadisticas.py).

Por qué un script aparte y no reutilizar get_genre_from_musicbrainz():
esa función busca género (tags) para el universo mucho más pequeño de
music_stats.db; aquí hace falta el año de lanzamiento (first-release-date,
que ya viene en la misma respuesta de búsqueda de MusicBrainz, sin
petición extra) para un universo ~17x mayor -- backfillear el historial
completo tardaría ~4h al ritmo de rate-limit de MusicBrainz (1.1s/consulta),
así que se procesa incrementalmente por popularidad (álbumes más
escuchados primero) y con límite por ejecución, pensado para un cron
diario propio (ver docker-compose.yml).

Uso:
    python3 enrich_scrobble_years.py --limit 2000
"""
import argparse
import os
import sqlite3
import sys
import time
from datetime import datetime, timezone
from typing import Optional

import requests

import base_propia
from lastfm_db import abrir_copia
try:
    from sopsdotenv import load_dotenv  # .env en claro o cifrado con sops
except ImportError:
    from dotenv import load_dotenv
MB_WS = os.environ.get("MB_BASE_URL", "http://127.0.0.1:8800/ws/2")  # mb_proxy (~/gits/pollo/mb_proxy)

_HERE = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(_HERE, ".env"))
load_dotenv(os.path.join(_HERE, "..", ".env"))

LASTFM_DB = os.getenv("LASTFM_DB", os.path.join(_HERE, "lastfm_stats.db"))
DB_PATH = os.getenv("MUSIC_DB", os.path.join(_HERE, "music_stats.db"))

MUSICBRAINZ_UA = "MusicCalendarExtractor/1.0 (your@email.com)"
MB_RATE_LIMIT = 1.1  # seconds between MusicBrainz requests -- mismo límite que extraer_estadisticas.py
# Cortes sueltos de musicbrainz.org (SSL EOF, timeouts, 503) son normales:
# se reintenta unas veces con espera creciente antes de rendirse.
MB_REINTENTOS = 3
MB_ESPERA_REINTENTO = 5  # s; se multiplica por el número de intento
# Si tras los reintentos siguen fallando unos pocos álbumes, no es un
# error (se reintentan mañana) y la salida no debe parecerlo, o
# ofelia-avisos manda un ⚠️. Solo se avisa si falla una parte grande.
FALLOS_RED_MIN_AVISO = 5
FALLOS_RED_PROPORCION_AVISO = 0.5
# ...o si MusicBrainz no responde a nada varios días seguidos (con pocos
# pendientes la regla anterior no saltaría nunca). Se cuenta en
# music_stats.db (tabla scrobble_years_estado), que es lo que persiste.
DIAS_SIN_MB_AVISO = 3
# Cuando MusicBrainz lleva un rato rechazando llamadas, mb_proxy deja de
# llamarle y contesta 503 al momento con Retry-After (hasta 900 s; 3600 si le
# cortan la conexión). Insistir antes no sirve: se espera lo que diga, hasta
# MB_PAUSA_MAX s en total por ejecución, y lo que falte queda para mañana.
MB_PAUSA_MIN = 60  # un Retry-After más corto es un 503 normal, se reintenta como tal
MB_PAUSA_MAX = 3700  # algo más de 1 h: el proxy suma 1 s a cada espera


class FalloTransitorio(Exception):
    """Fallo de red o de servidor (5xx/429) que tiene sentido reintentar."""


class ProxyEnPausa(Exception):
    """mb_proxy no está llamando a MusicBrainz; volverá a probar en `segundos`."""

    def __init__(self, segundos: int):
        super().__init__(f"mb_proxy en pausa {segundos} s")
        self.segundos = segundos


def _pausa_proxy(r: requests.Response) -> int:
    """Segundos de pausa que anuncia un 503 de mb_proxy, o 0 si no es una pausa."""
    try:
        segundos = int(r.headers.get("Retry-After", 0))
    except ValueError:  # también puede venir como fecha
        return 0
    return segundos if r.status_code == 503 and segundos >= MB_PAUSA_MIN else 0


def _es_transitorio(e: Exception) -> bool:
    if isinstance(e, (requests.ConnectionError, requests.Timeout)):
        return True  # incluye SSLError
    if isinstance(e, requests.HTTPError) and e.response is not None:
        return e.response.status_code == 429 or e.response.status_code >= 500
    return False

SCHEMA = """
CREATE TABLE IF NOT EXISTS scrobble_album_years (
    lastfm_album_id  INTEGER PRIMARY KEY,
    artist           TEXT NOT NULL,
    album            TEXT NOT NULL,
    release_year     INTEGER,
    fetched_at       TEXT NOT NULL
);
"""


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)
    conn.commit()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def get_release_year_from_musicbrainz(artist: str, album: str) -> Optional[int]:
    """Busca el release-group en MusicBrainz y devuelve el año de
    first-release-date del primer resultado, si lo hay -- ese campo ya
    viene en la respuesta de búsqueda, sin petición de detalle extra.

    Deja que un fallo de red/HTTP (timeout, 503 de MusicBrainz bajo
    carga, etc.) se propague como excepción en vez de devolver None --
    el llamador lo trata como "reintentar la próxima vez", no como
    "MusicBrainz no tiene el dato" (ver main(): solo se cachea
    release_year=None cuando la consulta respondió pero sin resultado
    usable, nunca cuando falló la petición)."""
    for intento in range(1, MB_REINTENTOS + 1):
        time.sleep(MB_RATE_LIMIT)
        try:
            r = requests.get(
                MB_WS + "/release-group",
                params={"query": f'release:"{album}" AND artist:"{artist}"', "fmt": "json", "limit": 1},
                headers={"User-Agent": MUSICBRAINZ_UA}, timeout=600,
            )
            pausa = _pausa_proxy(r)
            if pausa:
                raise ProxyEnPausa(pausa)
            r.raise_for_status()
            break
        except Exception as e:
            if not _es_transitorio(e):
                raise
            if intento == MB_REINTENTOS:
                raise FalloTransitorio(f"{type(e).__name__}: {e}") from e
            time.sleep(MB_ESPERA_REINTENTO * intento)
    rgs = r.json().get("release-groups", [])
    if not rgs:
        return None
    date_str = rgs[0].get("first-release-date", "")
    if not date_str or len(date_str) < 4:
        return None
    return int(date_str[:4])


def consultar_con_pausas(artist: str, album: str, esperado: float) -> tuple[Optional[int], float]:
    """(año, segundos esperados en total). Si mb_proxy está en pausa, espera a
    que acabe y repite; relanza ProxyEnPausa si se pasaría de MB_PAUSA_MAX."""
    while True:
        try:
            return get_release_year_from_musicbrainz(artist, album), esperado
        except ProxyEnPausa as e:
            if esperado + e.segundos > MB_PAUSA_MAX:
                raise
            time.sleep(e.segundos)
            esperado += e.segundos


def _dias_sin_musicbrainz(conn: sqlite3.Connection, todo_fallo: bool) -> int:
    """Ejecuciones seguidas en las que no respondió ninguna consulta
    (0 si en esta alguna respondió o no había nada que consultar)."""
    conn.execute("CREATE TABLE IF NOT EXISTS scrobble_years_estado (clave TEXT PRIMARY KEY, valor TEXT)")
    row = conn.execute("SELECT valor FROM scrobble_years_estado WHERE clave='sin_mb'").fetchone()
    try:
        previos = int(row[0]) if row else 0
    except ValueError:
        previos = 0
    n = previos + 1 if todo_fallo else 0
    conn.execute("INSERT OR REPLACE INTO scrobble_years_estado VALUES ('sin_mb', ?)", (str(n),))
    conn.commit()
    return n


def popular_scrobbled_albums(lastfm_conn: sqlite3.Connection) -> list[tuple[int, str, str, int]]:
    """(album_id, artist, album, scrobble_count) de lastfm_stats.db,
    ordenados de más a menos escuchado."""
    rows = lastfm_conn.execute("""
        SELECT al.album_id, ar.name, al.name, COUNT(*) AS n
        FROM   scrobbles s
        JOIN   albums  al ON al.album_id  = s.album_id
        JOIN   artists ar ON ar.artist_id = al.artist_id
        WHERE  s.album_id IS NOT NULL
        GROUP  BY al.album_id
        ORDER  BY n DESC
    """).fetchall()
    return rows


def rellenar_con_bases_propias(conn: sqlite3.Connection, candidatos: list) -> None:
    """Año de todos los álbumes que ya saben las bases propias: los nuevos, los que MusicBrainz no
    encontró (NULL) y los que trajo con el año de una reedición (el propio es anterior)."""
    guardados = dict(conn.execute("SELECT lastfm_album_id, release_year FROM scrobble_album_years"))
    nuevos = rellenos = corregidos = 0
    for album_id, artist, album, _ in candidatos:
        d = base_propia.disco(artist, album)
        if base_propia.fallos >= 3:
            break
        anio, previo = d.get("year"), guardados.get(album_id)
        if not anio or anio == previo:
            continue
        if previo:
            # lastfm_explorer también salió de búsquedas automáticas: no sirve para corregir
            if (anio > previo or d.get("aproximada") or d.get("ambiguo") or d.get("fuente_fecha") == "lastfm_explorer"):
                continue
            corregidos += 1
        elif album_id in guardados:
            rellenos += 1
        else:
            nuevos += 1
        conn.execute("INSERT OR REPLACE INTO scrobble_album_years (lastfm_album_id, artist, album, release_year, fetched_at) "
                     "VALUES (?,?,?,?,?)", (album_id, artist, album, anio, _now()))
    conn.commit()
    print(f"🗄️  Bases propias: {nuevos} nuevos, {rellenos} que MusicBrainz no encontró, {corregidos} corregidos")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--limit", type=int, default=2000,
                        help="máximo de álbumes nuevos a consultar en MusicBrainz esta ejecución")
    args = parser.parse_args()

    if not os.path.exists(LASTFM_DB):
        print(f"⚠️  Last.fm DB no encontrada en {LASTFM_DB!r} -- nada que hacer")
        return

    lastfm_conn = abrir_copia(LASTFM_DB)
    music_conn = sqlite3.connect(DB_PATH)
    init_db(music_conn)

    candidates = popular_scrobbled_albums(lastfm_conn)
    rellenar_con_bases_propias(music_conn, candidates)

    already_cached = {
        row[0] for row in music_conn.execute("SELECT lastfm_album_id FROM scrobble_album_years")
    }

    pending = [c for c in candidates if c[0] not in already_cached]
    print(f"📀 {len(candidates)} álbumes con scrobble, {len(already_cached)} ya en caché, "
          f"{len(pending)} pendientes -- procesando hasta {args.limit}")

    todo = pending[: args.limit]
    found, not_found, errors, hard_errors = 0, 0, 0, 0
    transitorios = []  # (artist, album, detalle) -- se imprimen al final
    esperado = 0.0     # s esperando a que mb_proxy salga de la pausa
    sin_consultar = 0  # álbumes que quedan al rendirse con mb_proxy en pausa
    for i, (album_id, artist, album, n) in enumerate(todo, 1):
        # En ambos casos no se cachea nada -- se reintenta en la próxima
        # ejecución (a diferencia de "MusicBrainz respondió pero sin dato
        # usable", que sí se cachea como release_year=NULL más abajo).
        try:
            year, esperado = consultar_con_pausas(artist, base_propia.limpio(artist, album), esperado)
        except ProxyEnPausa:
            sin_consultar = len(todo) - i + 1
            break
        except FalloTransitorio as e:
            transitorios.append((artist, album, str(e)))
            errors += 1
            continue
        except Exception as e:
            print(f"  ⚠ error para {artist} — {album}: {type(e).__name__}: {e}")
            errors += 1
            hard_errors += 1
            continue

        music_conn.execute(
            "INSERT INTO scrobble_album_years (lastfm_album_id, artist, album, release_year, fetched_at) "
            "VALUES (?,?,?,?,?)",
            (album_id, artist, album, year, _now()),
        )
        music_conn.commit()
        if year:
            found += 1
            print(f"  [{i}/{len(todo)}] {artist} — {album} ({n} scrobbles): {year}")
        else:
            not_found += 1
        if i % 50 == 0:
            print(f"  … {i}/{len(todo)}")

    # Con muchos fallos (MusicBrainz caído, sin red...) sí hay que enterarse:
    # se imprime el detalle tal cual y sale con código 1 para que avise.
    dias_sin_mb = _dias_sin_musicbrainz(music_conn, bool(todo) and len(transitorios) + sin_consultar == len(todo))
    caida = ((len(transitorios) >= FALLOS_RED_MIN_AVISO
              and len(transitorios) >= FALLOS_RED_PROPORCION_AVISO * len(todo))
             or dias_sin_mb >= DIAS_SIN_MB_AVISO)
    if dias_sin_mb >= DIAS_SIN_MB_AVISO:
        print(f"  ⚠ error de red: MusicBrainz no ha respondido a ninguna consulta en "
              f"{dias_sin_mb} ejecuciones seguidas")
    if sin_consultar:
        # Sin "error" en la línea: una pausa de mb_proxy no avisa por sí sola,
        # solo si se repite DIAS_SIN_MB_AVISO ejecuciones (arriba).
        print(f"  ↻ MusicBrainz ocupado y mb_proxy en pausa: {sin_consultar} álbumes sin consultar "
              f"(se reintentan mañana)")
    for artist, album, detalle in transitorios:
        if caida:
            print(f"  ⚠ error de red para {artist} — {album}: {detalle}")
        else:
            # Sin "error"/"SSLError"... en la línea: no es un fallo, solo
            # un corte puntual que se reintenta mañana.
            print(f"  ↻ sin respuesta de MusicBrainz tras {MB_REINTENTOS} intentos para "
                  f"{artist} — {album} (se reintenta mañana)")

    print(f"✅ {found} con año, {not_found} sin año, {errors + sin_consultar} sin respuesta (se reintentan) -- "
          f"{len(pending) - len(todo)} quedan para la próxima ejecución")
    lastfm_conn.close()
    music_conn.close()
    if caida or hard_errors:
        sys.exit(1)


if __name__ == "__main__":
    main()
