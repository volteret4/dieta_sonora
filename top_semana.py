#!/usr/bin/env python3
"""
Obtiene los discos más activos de Orpheus (top semanal, mensual y total)
y los añade a resultado_flacs.json y albums.csv (si no están ya). Cada
entrada guarda en "top10_period" de qué top viene (week/month/overall).

Uso:
    python top_semana.py              # top 25 de la semana
    python top_semana.py --limit 50   # ampliar el top
    python top_semana.py --dry-run    # solo muestra, no escribe
"""

import argparse
import csv
import json
import os
import time
from tools.sops_env import load_sops_env

import requests

try:
    load_sops_env()
except FileNotFoundError:
    # En Docker las variables llegan ya descifradas vía docker-compose (scripts/up.sh)
    pass

from ya_lo_tengo import qb_torrent_names, ya_lo_tengo

API_KEY      = os.getenv("ORPHEUS_APIKEY")
BASE_URL     = "https://orpheus.network/ajax.php"
JSON_FILE    = os.path.join(os.path.dirname(__file__), "resultado_flacs.json")
CSV_FILE     = os.path.join(os.path.dirname(__file__), "albums.csv")
HEADERS      = {"Authorization": API_KEY}

# Secciones de action=top10 que cuentan (la API devuelve también día, año,
# más descargados, más datos y mejor sembrados -- antes se mezclaban todas).
# En este orden: si un disco sale en varias, se queda el periodo más corto.
PERIODS      = ("week", "month", "overall")

TOP10_TIMEOUT  = int(os.getenv("TOP10_TIMEOUT", "90"))   # s por intento
TOP10_INTENTOS = int(os.getenv("TOP10_INTENTOS", "4"))
TOP10_ESPERA   = int(os.getenv("TOP10_ESPERA", "30"))    # s entre intentos



# ── Orpheus API ───────────────────────────────────────────────────────────────

def obtener_keys() -> tuple[str | None, str | None]:
    try:
        r = requests.get(BASE_URL, headers=HEADERS,
                         params={"action": "index"}, timeout=10)
        r.raise_for_status()
        data = r.json()
        if data.get("status") != "success":
            print(f"❌ API error: {data.get('error')}")
            return None, None
        return data["response"]["authkey"], data["response"]["passkey"]
    except Exception as e:
        print(f"❌ Error obteniendo llaves: {e}")
        return None, None


def obtener_top_semana(limit: int) -> list[dict]:
    """Devuelve lista de {artist, album, groupId, cover, period} de los tops
    semanal, mensual y total (period = "week" | "month" | "overall")."""
    # A la 1:00 Orpheus suele tener el top10 sin cachear y tarda más de 15 s
    # en calcularlo (del 2026-11-12 al 11-18 falló casi todas las noches por
    # "Read timed out"); después responde en <1 s. Se espera más y se
    # reintenta, también si salta su rate limit.
    error = ""
    for intento in range(1, TOP10_INTENTOS + 1):
        try:
            r = requests.get(BASE_URL, headers=HEADERS, params={
                "action": "top10",
                "type":   "week",
                "limit":  limit,
            }, timeout=TOP10_TIMEOUT)
            r.raise_for_status()
            data = r.json()
            if data.get("status") == "success":
                break
            error = f"API respondió error: {data.get('error')}"
        except Exception as e:
            error = f"Error obteniendo top10: {e}"
        if intento < TOP10_INTENTOS:
            print(f"⚠️  {error} (intento {intento}/{TOP10_INTENTOS}, "
                  f"reintento en {TOP10_ESPERA} s)")
            time.sleep(TOP10_ESPERA)
    else:
        print(f"❌ {error}")
        return []

    seen_groups: set = set()
    entries = []
    sections = {s.get("tag"): s for s in data.get("response", [])}
    for period in PERIODS:
        for item in sections.get(period, {}).get("results", []):
            if not isinstance(item, dict):
                continue
            artist   = (item.get("artist") or "").strip()
            album    = (item.get("groupName") or "").strip()
            group_id = item.get("groupID")
            if artist and album and group_id and group_id not in seen_groups:
                seen_groups.add(group_id)
                entries.append({
                    "artist":  artist,
                    "album":   album,
                    "groupId": group_id,
                    "cover":   item.get("wikiImage", ""),
                    "period":  period,
                })
    return entries


def buscar_grupo(group_id: int, authkey: str, passkey: str) -> dict | None:
    """Obtiene datos completos de un grupo (torrents FLAC) por groupId."""
    try:
        r = requests.get(BASE_URL, headers=HEADERS, params={
            "action": "torrentgroup",
            "id":     group_id,
        }, timeout=10)
        r.raise_for_status()
        data = r.json()
        response = data.get("response")
        if not isinstance(response, dict):
            return None
        return response
    except Exception as e:
        print(f"  ⚠️  Error obteniendo grupo {group_id}: {e}")
        return None


# ── CSV helpers ───────────────────────────────────────────────────────────────

def _leer_csv() -> list[dict]:
    if not os.path.exists(CSV_FILE):
        return []
    with open(CSV_FILE, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        return list(reader) if reader.fieldnames else []


def _escribir_csv(rows: list[dict]):
    fieldnames = list(dict.fromkeys(k for r in rows for k in r))
    if "type" in fieldnames:
        fieldnames.remove("type")
        fieldnames.append("type")
    with open(CSV_FILE, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--limit", type=int, default=25,
                        help="Número de entradas del top a procesar (default: 25)")
    parser.add_argument("--dry-run", action="store_true",
                        help="Solo muestra qué añadiría, sin escribir nada")
    args = parser.parse_args()

    if not API_KEY:
        print("❌ ORPHEUS_APIKEY no encontrada en el entorno")
        return

    authkey, passkey = obtener_keys()
    if not authkey:
        return

    # Cargar JSON existente para deduplicar
    resultados: list[dict] = []
    if os.path.exists(JSON_FILE):
        with open(JSON_FILE, encoding="utf-8") as f:
            resultados = json.load(f)
    ya_en_json: set[str] = {
        f"{r['artist'].lower()}|{r['album'].lower()}" for r in resultados
    }

    print(f"🏆 Obteniendo top {args.limit} semanal, mensual y total de Orpheus...")
    top = obtener_top_semana(args.limit)
    print(f"   {len(top)} entradas recibidas\n")

    csv_rows   = _leer_csv()
    ya_en_csv  = {
        f"{r.get('artist','').lower()}|{r.get('album','').lower()}"
        for r in csv_rows
    }

    print("🔍 Comprobando qué discos del top ya tienes en qBittorrent/Airsonic...")
    torrent_names = qb_torrent_names()

    nuevos_json = 0
    nuevos_csv  = 0
    omitidos    = 0

    for item in top:
        artist  = item["artist"]
        album   = item["album"]
        key     = f"{artist.lower()}|{album.lower()}"

        print(f"  🎵 [{item['period']}] {artist} — {album}")

        # ── Omitir si ya lo tengo en Airsonic/qBittorrent (redundante) ────────
        if key not in ya_en_json and ya_lo_tengo(artist, album, torrent_names):
            print("     ⏭️  Ya lo tienes en Airsonic/qBittorrent, se omite")
            omitidos += 1
            continue

        # ── Añadir al JSON ────────────────────────────────────────────────────
        if key not in ya_en_json:
            group_id = item["groupId"]
            if not group_id:
                print("     ⚠️  Sin groupId, saltando")
                continue

            time.sleep(1.5)
            grupo_data = buscar_grupo(group_id, authkey, passkey)
            if not grupo_data:
                print("     ⚠️  Sin datos del grupo")
                continue

            torrents = grupo_data.get("torrents", [])
            flacs    = [t for t in torrents if t.get("format") == "FLAC"]
            if not flacs:
                print("     — Sin FLACs")
                continue

            grupo_info = {
                "groupId":  group_id,
                "cover":    item["cover"],
                "webUrl":   f"https://orpheus.network/torrents.php?id={group_id}",
                "flacCount": len(flacs),
                "torrents": [
                    {
                        "torrentId":    t["id"],
                        "media":        t.get("media"),
                        "encoding":     t.get("encoding"),
                        "remasterYear": t.get("remasterYear"),
                        "remasterTitle": t.get("remasterTitle"),
                        "fileCount":    t.get("fileCount"),
                        "size":         t.get("size"),
                        "downloadUrl":  (
                            f"https://orpheus.network/torrents.php"
                            f"?action=download&id={t['id']}"
                            f"&authkey={authkey}&torrent_pass={passkey}&usetoken=1"
                        ),
                    }
                    for t in flacs
                ],
            }

            entrada = {"artist": artist, "album": album, "groups": [grupo_info],
                       "top10_period": item["period"]}
            if not args.dry_run:
                resultados.append(entrada)
                ya_en_json.add(key)
                with open(JSON_FILE, "w", encoding="utf-8") as f:
                    json.dump(resultados, f, indent=4, ensure_ascii=False)
            nuevos_json += 1
            print(f"     ✅ Añadido al JSON ({len(flacs)} FLACs)")
        else:
            print("     — Ya en JSON")
            # Entradas de antes de guardar el periodo: se etiquetan al volver a salir
            for r in resultados:
                if f"{r['artist'].lower()}|{r['album'].lower()}" == key and not r.get("top10_period"):
                    r["top10_period"] = item["period"]
                    if not args.dry_run:
                        with open(JSON_FILE, "w", encoding="utf-8") as f:
                            json.dump(resultados, f, indent=4, ensure_ascii=False)

        # ── Añadir al CSV ─────────────────────────────────────────────────────
        if key not in ya_en_csv:
            row = {"artist": artist, "album": album, "type": "top10"}
            if not args.dry_run:
                csv_rows.append(row)
                ya_en_csv.add(key)
                _escribir_csv(csv_rows)
            nuevos_csv += 1
            print(f"     📋 Añadido al CSV")

        time.sleep(0.5)

    print(f"\n{'[DRY RUN] ' if args.dry_run else ''}✅ Nuevos en JSON: {nuevos_json} | Nuevos en CSV: {nuevos_csv} | Omitidos (ya los tienes): {omitidos}")


if __name__ == "__main__":
    main()
