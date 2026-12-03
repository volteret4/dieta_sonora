import requests
import csv
import json
import time
import os
from datetime import datetime
from tools.sops_env import load_sops_env
from ya_lo_tengo import qb_torrent_names, ya_lo_tengo

try:
    load_sops_env()
except FileNotFoundError:
    # En Docker las variables llegan ya descifradas vía docker-compose (scripts/up.sh)
    pass

API_KEY = os.getenv("ORPHEUS_APIKEY")
BASE_URL = "https://orpheus.network/ajax.php"
JSON_FILENAME = "resultado_flacs.json"
CSV_FILENAME = "albums.csv"

HEADERS = {
    "Authorization": API_KEY
}

# Orpheus limita las peticiones a su API y responde 429 un rato si se pasa.
# top_semana.py la usa justo antes en main.sh, y del 2026-11-20 al 12-03 la
# primera llamada de aquí (action=index) daba 429 todas las noches, así que
# no se buscaba nada. Se espera y se reintenta antes de rendirse.
ORPHEUS_429_INTENTOS = int(os.getenv("ORPHEUS_429_INTENTOS", "4"))
ORPHEUS_429_ESPERA = int(os.getenv("ORPHEUS_429_ESPERA", "30"))  # s, sin Retry-After


def orpheus_get(params, timeout=10):
    """GET a la API de Orpheus, reintentando si responde 429."""
    for intento in range(1, ORPHEUS_429_INTENTOS + 1):
        r = requests.get(BASE_URL, headers=HEADERS, params=params, timeout=timeout)
        if r.status_code != 429 or intento == ORPHEUS_429_INTENTOS:
            return r
        try:
            espera = int(r.headers.get("Retry-After", ""))
        except ValueError:
            espera = ORPHEUS_429_ESPERA * intento
        print(f" ⏳ Orpheus 429 (límite de peticiones), reintento {intento}/{ORPHEUS_429_INTENTOS - 1} en {espera} s")
        time.sleep(espera)




def obtener_keys():
    try:
        r = orpheus_get({"action": "index"})
        if r.status_code != 200:
            print(f" Error {r.status_code}: Credenciales inválidas o baneo temporal.")
            return None, None
        data = r.json()
        if data.get("status") != "success":
            print(f" La API respondió error: {data.get('error')}")
            return None, None
        return data["response"]["authkey"], data["response"]["passkey"]
    except Exception as e:
        print(f" Fallo crítico al obtener llaves: {e}")
        return None, None

def buscar_album(artista, album, authkey, passkey):
    resultado_album = {"artist": artista, "album": album, "groups": []}
    try:
        r = orpheus_get({
            "action": "browse", "artistname": artista, "groupname": album
        })
        data = r.json()
    except:
        return resultado_album

    if data.get("status") != "success" or not data.get("response"):
        return resultado_album

    for grupo in data["response"]["results"]:
        group_id = grupo["groupId"]
        time.sleep(1.5) # Rate limit preventivo

        try:
            r2 = orpheus_get({
                "action": "torrentgroup", "id": group_id
            })
            data2 = r2.json()
            response_data = data2.get("response")
            if not isinstance(response_data, dict): continue

            torrents = response_data.get("torrents", [])
        except:
            continue

        flacs = [t for t in torrents if t.get("format") == "FLAC"]
        if not flacs: continue

        grupo_info = {
            "groupId": group_id,
            "cover": grupo.get("cover"),
            "webUrl": f"https://orpheus.network/torrents.php?id={group_id}",
            "flacCount": len(flacs),
            "torrents": []
        }

        for t in flacs:
            grupo_info["torrents"].append({
                "torrentId": t["id"],
                "media": t.get("media"),
                "encoding": t.get("encoding"),
                "remasterYear": t.get("remasterYear"),
                "remasterTitle": t.get("remasterTitle"),
                "fileCount": t.get("fileCount"),
                "size": t.get("size"),
                "downloadUrl": f"https://orpheus.network/torrents.php?action=download&id={t['id']}&authkey={authkey}&torrent_pass={passkey}&usetoken=1"
            })
        resultado_album["groups"].append(grupo_info)
    return resultado_album

def main():
    # 1. Cargar historial para evitar duplicados
    resultados_totales = []
    procesados_set = set()
    if os.path.exists(JSON_FILENAME):
        with open(JSON_FILENAME, "r", encoding="utf-8") as f:
            resultados_totales = json.load(f)
            for item in resultados_totales:
                procesados_set.add(f"{item['artist'].lower()}|{item['album'].lower()}")

    authkey, passkey = obtener_keys()
    if not authkey: return

    # 2. Leer CSV completo para poder reescribirlo después
    filas_csv = []
    with open(CSV_FILENAME, "r", encoding="utf-8") as csvfile:
        reader = csv.reader(csvfile)
        filas_csv = list(reader)[1:]

    # 3. Procesar y actualizar
    cambios_realizados = False
    fecha_hoy = datetime.now().strftime("%Y-%m-%d")

    print("🔍 Comprobando qué discos ya tienes en qBittorrent/Airsonic...")
    torrent_names = qb_torrent_names()

    for i, fila in enumerate(filas_csv):
        if len(fila) < 2: continue

        artista, album = fila[0].strip(), fila[1].strip()
        # Si ya está en el JSON, saltar
        if f"{artista.lower()}|{album.lower()}" in procesados_set:
            continue

        # Si ya lo tienes en Airsonic/qBittorrent, no tiene sentido buscarlo
        # en Orpheus ni mostrarlo como "nuevo" -- sería redundante.
        if ya_lo_tengo(artista, album, torrent_names):
            print(f" ⏭️  {artista} - {album}: ya lo tienes, se omite")
            continue

        print(f" Buscando: {artista} - {album}")
        resultado = buscar_album(artista, album, authkey, passkey)

        # Solo guardamos y marcamos si se encontraron grupos/torrents
        if resultado["groups"]:
            resultados_totales.append(resultado)
            # Añadir fecha a la fila del CSV
            if len(fila) == 2:
                filas_csv[i].append(fecha_hoy)
            else:
                filas_csv[i][2] = fecha_hoy

            cambios_realizados = True

            # Guardado incremental del JSON
            with open(JSON_FILENAME, "w", encoding="utf-8") as f:
                json.dump(resultados_totales, f, indent=4, ensure_ascii=False)

            # Guardado incremental del CSV
            with open(CSV_FILENAME, "w", newline='', encoding="utf-8") as csvfile:
                writer = csv.writer(csvfile)
                writer.writerows(filas_csv)

            print(f"  [+] ¡Encontrado y marcado!")
        else:
            print(f"  [-] Sin resultados FLAC.")

        time.sleep(2) # Pausa amigable entre búsquedas

    print("\n--- Tarea finalizada ---")

if __name__ == "__main__":
    main()
