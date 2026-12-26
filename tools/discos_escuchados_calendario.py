#!/usr/bin/env python3
"""
Script para marcar discos escuchados basándose en scrobbles (ListenBrainz, Last.fm o Navidrome)

Desde el 1-12-2026 Last.fm exige cuenta Pro para user.getrecenttracks (error 33,
403), así que primero se lee ListenBrainz (LB_USERNAME) y Last.fm queda de
respaldo. Desde el 1-12-2026 MetaBrainz también bloquea la IP de casa, así que
el último respaldo es el historial de Navidrome (tabla scrobbles de su BD,
NAVIDROME_DB). El orden se cambia con SCROBBLES_FUENTES (por defecto
"listenbrainz,lastfm,navidrome"). Si ninguna fuente responde, sale con código 1.

Marca como hechas las tareas «Artista - Disco» que ya has escuchado, en Radicale
(tareas VTODO), en una lista de Google Tasks o en las dos: lo decide
CALENDAR_BACKENDS (ver calendario.py).

Uso:
    python discos_escuchados_calendario.py              # Revisa el último día
    python discos_escuchados_calendario.py --since 7    # Revisa los últimos 7 días

Ejecutar diariamente con crontab para sincronizar automáticamente
"""

import re
import sqlite3
import requests
import sys
import argparse
import time
from datetime import datetime, timedelta
import os
import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from tools.sops_env import load_sops_env
import pytz

try:
    load_sops_env()
except FileNotFoundError:
    # En Docker las variables llegan ya descifradas vía docker-compose (scripts/up.sh)
    pass

import calendario  # noqa: E402  (después de cargar las variables)


# ==================== CONFIGURACIÓN ====================
LASTFM_API_KEY = os.getenv("LASTFM_API_KEY")
LASTFM_USERNAME = os.getenv("LASTFM_USERNAME")
# Usuario de ListenBrainz (el de music-fuzzy/config/jaangle/players/Pollo.json)
LB_USERNAME = os.getenv("LB_USERNAME", "guevifrito")
LB_TOKEN = os.getenv("LB_TOKEN")
FUENTES = [f.strip().lower() for f in
           os.getenv("SCROBBLES_FUENTES", "listenbrainz,lastfm,navidrome").split(",") if f.strip()]
# Navidrome: BD (solo lectura) y usuarios a contar (vacío = todos)
NAVIDROME_DB = os.getenv("NAVIDROME_DB",
                         "/home/pepe/contenedores/musica/navidrome/data/navidrome.db")
NAVIDROME_USUARIOS = [u.strip() for u in
                      os.getenv("NAVIDROME_USUARIOS", "").split(",") if u.strip()]
# Si el calendario no responde (Radicale se atasca minutos enteros cuando otro cliente
# ocupa todas sus conexiones), segundos de espera antes de cada reintento
CALENDARIO_ESPERAS = [int(s) for s in
                      os.getenv("CALENDARIO_ESPERAS", "60,120,240").split(",") if s.strip()]
# Las de cada destino (Radicale o Google) las pide calendario.py al abrirlo


class ErrorScrobbles(Exception):
    """La fuente de scrobbles no ha respondido bien."""


# ==================== FUNCIONES ====================

def _start_timestamp(days):
    """Hace X días a las 00:00 (hora local), en segundos Unix."""
    start_date = datetime.now() - timedelta(days=days)
    start_date = start_date.replace(hour=0, minute=0, second=0, microsecond=0)
    return int(start_date.timestamp())


def get_scrobbles_listenbrainz(days=1):
    """
    Álbumes escuchados desde hace X días según ListenBrainz.
    Pagina hacia atrás con max_ts hasta pasar del inicio del período.
    """
    if not LB_USERNAME:
        raise ErrorScrobbles("falta LB_USERNAME")
    url = f"https://api.listenbrainz.org/1/user/{LB_USERNAME}/listens"
    headers = {"Authorization": f"Token {LB_TOKEN}"} if LB_TOKEN else {}
    min_ts = _start_timestamp(days)
    albums = set()
    params = {"count": 1000}  # de lo más reciente hacia atrás
    for _ in range(50):  # tope de seguridad: 50 páginas de 1000 escuchas
        try:
            response = requests.get(url, params=params, headers=headers, timeout=30)
            response.raise_for_status()
            listens = response.json()["payload"]["listens"]
        except Exception as e:
            raise ErrorScrobbles(f"ListenBrainz ({LB_USERNAME}): {e}") from e
        for listen in listens:
            if listen.get("listened_at", 0) < min_ts:
                continue
            meta = listen.get("track_metadata") or {}
            artist = meta.get("artist_name", "")
            album = meta.get("release_name", "")
            if artist and album:
                albums.add((artist, album))
        if not listens:
            break
        oldest = min(l["listened_at"] for l in listens)
        if oldest < min_ts or len(listens) < params["count"]:
            break
        params = {"count": 1000, "max_ts": oldest}
    return albums


def get_scrobbles_navidrome(days=1):
    """
    Álbumes escuchados desde hace X días según el historial de Navidrome
    (tabla scrobbles, que guarda cada reproducción). Abre la BD en solo lectura.
    """
    if not os.path.exists(NAVIDROME_DB):
        raise ErrorScrobbles(f"Navidrome: no existe {NAVIDROME_DB}")
    sql = """SELECT COALESCE(NULLIF(m.album_artist, ''), m.artist), m.album
             FROM scrobbles s
             JOIN media_file m ON m.id = s.media_file_id
             JOIN user u ON u.id = s.user_id
             WHERE s.submission_time >= ?"""
    params = [_start_timestamp(days)]
    if NAVIDROME_USUARIOS:
        sql += f" AND u.user_name IN ({','.join('?' * len(NAVIDROME_USUARIOS))})"
        params += NAVIDROME_USUARIOS
    try:
        con = sqlite3.connect(f"file:{NAVIDROME_DB}?mode=ro", uri=True, timeout=30)
        try:
            filas = con.execute(sql, params).fetchall()
        finally:
            con.close()
    except sqlite3.Error as e:
        raise ErrorScrobbles(f"Navidrome: {e}") from e
    return {(artist, album) for artist, album in filas if artist and album}


def get_scrobbles_since(days=1):
    """
    Álbumes escuchados desde hace X días, de la primera fuente de FUENTES
    que responda. Si fallan todas, lanza ErrorScrobbles.
    """
    errores = []
    for fuente in FUENTES:
        funcion = {"listenbrainz": get_scrobbles_listenbrainz,
                   "lastfm": get_scrobbles_lastfm,
                   "navidrome": get_scrobbles_navidrome}.get(fuente)
        if not funcion:
            errores.append(f"fuente desconocida: {fuente}")
            continue
        try:
            albums = funcion(days)
        except ErrorScrobbles as e:
            errores.append(str(e))
            continue
        # Si ha respondido una de respaldo, los fallos anteriores solo se
        # nombran: su detalle (SSLError…) haría que tg_run avisara con ⚠️
        # cada hora. Si fallan todas, el detalle sale en la excepción.
        caidas = FUENTES[:FUENTES.index(fuente)]
        if caidas:
            print(f"  · sin respuesta de {', '.join(caidas)}; se usa {fuente}")
        period_text = f"los últimos {days} días" if days > 1 else "el último día"
        print(f"✓ {fuente}: {len(albums)} álbumes únicos escuchados en {period_text}")
        return list(albums)
    raise ErrorScrobbles("; ".join(errores) or "no hay fuentes configuradas")


def get_scrobbles_lastfm(days=1):
    """
    Obtiene los scrobbles desde hace X días desde Last.fm
    Retorna una lista de tuplas (artista, álbum)

    Args:
        days: Número de días hacia atrás para buscar scrobbles (por defecto 1)
    """
    if not (LASTFM_API_KEY and LASTFM_USERNAME):
        raise ErrorScrobbles("Last.fm: faltan LASTFM_API_KEY/LASTFM_USERNAME")
    url = os.environ.get("LASTFM_API_URL", "http://192.168.1.133:8770/2.0/")
    unix_timestamp = _start_timestamp(days)

    params = {
        'method': 'user.getrecenttracks',
        'user': LASTFM_USERNAME,
        'api_key': LASTFM_API_KEY,
        'from': unix_timestamp,
        'format': 'json',
        'limit': 200  # Ajusta si escuchas más de 200 canciones al día
    }

    try:
        response = requests.get(url, params=params, timeout=30)
        data = response.json() if response.content else {}
        if not response.ok or 'error' in data:
            # No mostrar la URL: lleva la api_key
            detalle = data.get('message') or f"HTTP {response.status_code}"
            raise ErrorScrobbles(f"Last.fm: {detalle}")

        albums = set()  # Usamos set para evitar duplicados

        if 'recenttracks' in data and 'track' in data['recenttracks']:
            tracks = data['recenttracks']['track']

            # Si solo hay un track, viene como dict en vez de lista
            if isinstance(tracks, dict):
                tracks = [tracks]

            for track in tracks:
                # Ignorar el "now playing" (sin timestamp)
                if '@attr' in track and 'nowplaying' in track['@attr']:
                    continue

                artist = track['artist'].get('#text', '') if isinstance(track['artist'], dict) else track['artist']
                album = track['album'].get('#text', '') if isinstance(track['album'], dict) else track['album']

                # Solo añadir si tiene álbum
                if album and artist:
                    albums.add((artist, album))

        return albums

    except ErrorScrobbles:
        raise
    except Exception as e:
        raise ErrorScrobbles(f"Last.fm: {e}") from e


def normalize_text(text):
    """
    Normaliza el texto eliminando contenido entre paréntesis, corchetes y llaves
    y convirtiendo a minúsculas para comparación
    Maneja tanto grupos cerrados como no cerrados
    """
    # Primero eliminar grupos cerrados (), [], {}
    text = re.sub(r'\s*\([^)]*\)', '', text)
    text = re.sub(r'\s*\[[^\]]*\]', '', text)
    text = re.sub(r'\s*\{[^}]*\}', '', text)

    # Luego eliminar grupos sin cerrar (desde el símbolo de apertura hasta el final)
    # Esto maneja casos como "Album (2024" donde falta el paréntesis de cierre
    text = re.sub(r'\s*\([^)]*$', '', text)  # Paréntesis sin cerrar al final
    text = re.sub(r'\s*\[[^\]]*$', '', text)  # Corchete sin cerrar al final
    text = re.sub(r'\s*\{[^}]*$', '', text)   # Llave sin cerrar al final

    # Limpiar espacios múltiples y convertir a minúsculas
    text = re.sub(r'\s+', ' ', text).strip().lower()

    # Reemplazar '&' por 'and' para consistencia
    text = text.replace('&', ' and ')

    # Eliminar caracteres especiales de puntuación (puntos, comas)
    text = re.sub(r'[^\w\s]', '', text)

    # Limpiar espacios múltiples y convertir a minúsculas
    text = re.sub(r'\s+', ' ', text).strip().lower()


    return text


def normalize_for_comparison(artist, album):
    """
    Normaliza artista y álbum para comparación
    Elimina contenido entre paréntesis, corchetes y llaves,
    y normaliza espacios y mayúsculas/minúsculas
    """
    artist_normalized = normalize_text(artist)
    album_normalized = normalize_text(album)

    return (artist_normalized, album_normalized)


def extract_artist_album(task_summary):
    # Intentar separar por el guion que divide Artista - Álbum
    if ' - ' in task_summary:
        parts = task_summary.split(' - ', 1)
        # Normalizamos individualmente después de separar
        artist = normalize_text(parts[0])
        album = normalize_text(parts[1])
        return (artist, album)
    return None


def get_pending_tasks(tasks):
    """[(tarea, artista, álbum, resumen)] de las tareas pendientes con forma «Artista - Disco»."""
    out = []
    for summary, handle in tasks.pending():
        artist_album = extract_artist_album(summary)
        if artist_album:
            out.append((handle, artist_album[0], artist_album[1], summary))
    print(f"✓ {tasks.label}: {len(out)} tareas de discos pendientes")
    return out


def es_fallo_de_conexion(e):
    """True si no hubo respuesta (timeout, conexión rechazada, DNS); una contraseña mala no."""
    # Por nombre: caldav usa requests o niquests según la versión, con clases distintas
    nombres = {c.__name__ for c in type(e).__mro__}
    return bool(nombres & {"ConnectionError", "Timeout", "TimeoutError"})


def abrir_tareas(backend):
    """(lista de tareas, tareas pendientes) de un destino, reintentando si no responde."""
    for espera in [*CALENDARIO_ESPERAS, None]:
        try:
            tasks = calendario.task_list(backend)
            print("\n[3/4] Obteniendo tareas pendientes...")
            return tasks, get_pending_tasks(tasks)
        except Exception as e:
            if espera is None or not es_fallo_de_conexion(e):
                raise
            # Sin el detalle: si el reintento va bien, tg_run no debe avisar
            print(f"  · {backend} no responde; se reintenta en {espera} s", flush=True)
            time.sleep(espera)


def main():
    """
    Función principal
    """
    # Parsear argumentos de línea de comandos
    parser = argparse.ArgumentParser(
        description='Sincroniza scrobbles (ListenBrainz/Last.fm/Navidrome) con tus tareas de discos (Radicale y/o Google Tasks)'
    )
    parser.add_argument(
        '--since',
        type=int,
        default=1,
        metavar='DÍAS',
        help='Número de días hacia atrás para buscar scrobbles (por defecto: 1)'
    )
    args = parser.parse_args()

    # Validar que el número de días sea positivo
    if args.since < 1:
        print("✗ Error: El número de días debe ser al menos 1")
        sys.exit(1)

    # Modo debug (puedes activarlo con una variable de entorno)
    DEBUG = os.getenv("DEBUG", "false").lower() == "true"

    print("=" * 60)
    print(f"Sincronización scrobbles → tareas de discos - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    period_text = f"últimos {args.since} días" if args.since > 1 else "último día"
    print(f"Período: {period_text}")
    print("=" * 60)

    # 1. Obtener scrobbles
    print(f"\n[1/4] Obteniendo scrobbles ({', '.join(FUENTES)}; {period_text})...")
    try:
        scrobbled_albums = get_scrobbles_since(args.since)
    except ErrorScrobbles as e:
        print(f"✗ Error al obtener scrobbles: {e}")
        sys.exit(1)

    if not scrobbled_albums:
        print(f"\n✓ No hay scrobbles para procesar ({period_text})")
        return

    # Normalizar los álbumes scrobbleados usando la misma función que las tareas
    scrobbled_normalized = set()
    for artist, album in scrobbled_albums:
        normalized = normalize_for_comparison(artist, album)
        scrobbled_normalized.add(normalized)

    print(f"\nÁlbumes scrobbleados:")
    for artist, album in sorted(scrobbled_albums):
        normalized = normalize_for_comparison(artist, album)
        if DEBUG:
            print(f"  • {artist} - {album}")
            print(f"    → Normalizado: {normalized[0]} - {normalized[1]}")
        else:
            print(f"  • {artist} - {album}")

    # 2-4. En cada destino: tareas pendientes y marcar las escuchadas
    completed_count, failed = 0, False
    for backend in calendario.backends():
        print(f"\n[2/4] Conectando a {backend}...")
        try:
            tasks, pending_tasks = abrir_tareas(backend)
        except Exception as e:  # un destino caído no impide revisar el otro
            print(f"✗ Error con {backend}: {e}")
            failed = True
            continue

        print("\n[4/4] Comparando y marcando tareas completadas...")
        for handle, artist, album, original_summary in pending_tasks:
            if DEBUG:
                print(f"\n  Comparando tarea: {original_summary}")
                print(f"    → Normalizada: {artist} - {album}")
            if (artist, album) in scrobbled_normalized:
                print(f"\n  ✓ Coincidencia encontrada: {original_summary}")
                try:
                    tasks.complete(handle)
                    completed_count += 1
                    print(f"    → Marcada como completada ({tasks.label})")
                except Exception as e:
                    print(f"    → Error al marcar como completada: {e}")
            elif DEBUG:
                print(f"    → No coincide con ningún scrobble")

    # Resumen final
    print("\n" + "=" * 60)
    print(f"Resumen: {completed_count} tarea(s) marcada(s) como completada(s)")
    print("=" * 60)
    if failed:
        sys.exit(1)


if __name__ == '__main__':
    main()
