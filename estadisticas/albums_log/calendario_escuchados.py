#!/usr/bin/env python3
"""Calendario «Discos escuchados» de Radicale: un evento de día completo por disco, el día en que se escuchó
por primera vez, según la base de scrobbles (lastfm_stats.db).

Un disco cuenta como escuchado la primera vez que suenan ESCUCHADOS_MIN_CANCIONES canciones distintas suyas (4)
en ESCUCHADOS_VENTANA_HORAS horas (12); así no entran las canciones sueltas de sesiones y playlists. Las ediciones
(Deluxe, Remastered, Disc 2…) y los «feat.» se juntan con el disco. Los recopilatorios, donde cada canción es de un
artista, salen como «Varios artistas - Disco».

Los discos ya añadidos se apuntan en la tabla calendario_escuchados de music_stats.db: cada pasada añade solo los
nuevos, y un evento borrado o editado a mano en el calendario se queda como está.

Uso: calendario_escuchados.py [--dry-run] [--rehacer]
  --dry-run   enseña lo que añadiría, sin escribir nada
  --rehacer   olvida lo apuntado y vuelve a escribir todos los discos (p. ej. si se borró el calendario)

Variables: RADICALE_URL, RADICALE_USERNAME, RADICALE_PW, RADICALE_CALENDAR (ruta base, /usuario/;
vacía si RADICALE_URL ya la lleva), LASTFM_DB, MUSIC_DB y, opcionales, ESCUCHADOS_CALENDARIO (discos_escuchados), ESCUCHADOS_MIN_CANCIONES,
ESCUCHADOS_VENTANA_HORAS y ESCUCHADOS_TZ (Europe/Madrid).
"""
import argparse
import hashlib
import os
import re
import sqlite3
import sys
import unicodedata
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import requests
from icalendar import Calendar, Event

AQUI = os.path.dirname(os.path.abspath(__file__))
LASTFM_DB = os.getenv("LASTFM_DB", os.path.join(AQUI, "lastfm_stats.db"))
MUSIC_DB = os.getenv("MUSIC_DB", os.path.join(AQUI, "music_stats.db"))
CALENDARIO = os.getenv("ESCUCHADOS_CALENDARIO", "discos_escuchados")
MIN_CANCIONES = int(os.getenv("ESCUCHADOS_MIN_CANCIONES", "4"))
VENTANA = int(float(os.getenv("ESCUCHADOS_VENTANA_HORAS", "12")) * 3600)
TZ = ZoneInfo(os.getenv("ESCUCHADOS_TZ", "Europe/Madrid"))

VARIOS = "Varios artistas"
MIN_ARTISTAS_VARIOS = 3
SIN_NOMBRE = {"", "undefined", "unknown", "unknown album", "none", "null", "untitled album"}

_EDICION = (r"deluxe|remaster\w*|edition|edici[oó]n|version|expanded|bonus|reissue|anniversary|explicit|mono|stereo|"
            r"dis[ck]\s*\d+|cd\s*\d+|\d+\s*-?bit|flac|vinyl|japan\w*")
RE_EDICION = re.compile(rf"\s*[(\[{{][^)\]}}]*\b(?:{_EDICION})\b[^)\]}}]*[)\]}}]?", re.I)
RE_DISCO_N = re.compile(r"[\s,:-]+(?:dis[ck]|cd)\s*\d+\s*$", re.I)
RE_FEAT = re.compile(r"\s+[(\[]?(?:feat|ft|featuring)\b.*$|\s*[•;].*$", re.I)


def clave(s):
    """Minúsculas, sin tildes ni puntuación."""
    s = unicodedata.normalize("NFD", s.lower().replace("&", " and "))
    s = "".join(c for c in s if unicodedata.category(c) != "Mn")
    return re.sub(r"[\W_]+", " ", s).strip() or re.sub(r"\s+", " ", s).strip()


def sin_edicion(album):
    return RE_DISCO_N.sub("", RE_EDICION.sub("", album)).strip() or album.strip()


def artista_principal(artista):
    return RE_FEAT.sub("", artista).strip() or artista.strip()


def primera_escucha(plays):
    """(inicio, canciones distintas) de la primera ventana con MIN_CANCIONES canciones distintas, o None.
    plays: [(ts, canción, …)] ordenadas."""
    fin, dentro = 0, Counter()
    for i, play in enumerate(plays):
        while fin < len(plays) and plays[fin][0] < play[0] + VENTANA:
            dentro[plays[fin][1]] += 1
            fin += 1
        if len(dentro) >= MIN_CANCIONES:
            return play[0], len(dentro)
        dentro[play[1]] -= 1
        if not dentro[play[1]]:
            del dentro[play[1]]
    return None


def cargar_escuchas(ruta):
    # immutable: la base está en WAL y el volumen montado en solo lectura
    con = sqlite3.connect(f"file:{ruta}?mode=ro&immutable=1", uri=True)
    try:
        return con.execute(
            """SELECT s.ts, s.track, ar.name, al.name
               FROM scrobbles s JOIN albums al ON al.album_id = s.album_id
                                JOIN artists ar ON ar.artist_id = al.artist_id
               ORDER BY s.ts, s.scrobble_id""").fetchall()
    finally:
        con.close()


def discos_escuchados(filas):
    """[{uid, artista, album, ts, canciones, antes}] por orden de escucha."""
    por_disco, por_album = defaultdict(list), defaultdict(list)
    nombres, albumes = defaultdict(Counter), defaultdict(Counter)
    for ts, cancion, artista, album in filas:
        if clave(album) in SIN_NOMBRE:
            continue
        principal, titulo = artista_principal(artista), sin_edicion(album)
        ka, kd = clave(principal), clave(titulo)
        play = (ts, clave(cancion), ka)
        por_disco[ka, kd].append(play)
        por_album[kd].append(play)
        nombres[ka][principal] += 1
        albumes[ka, kd][titulo] += 1
        albumes[None, kd][titulo] += 1

    out, de_un_artista = [], defaultdict(list)

    def anotar(ka, kd, artista, plays, ts, n):
        out.append({"uid": hashlib.sha1(f"{ka or '*varios*'}|{kd}".encode()).hexdigest()[:24],
                    "artista": artista, "album": albumes[ka, kd].most_common(1)[0][0],
                    "ts": ts, "canciones": n, "antes": plays[0][0] if plays[0][0] < ts else None})

    for (ka, kd), plays in por_disco.items():
        r = primera_escucha(plays)
        if r:
            de_un_artista[kd].append(r[0])
            anotar(ka, kd, nombres[ka].most_common(1)[0][0], plays, *r)
    for kd, plays in por_album.items():
        r = primera_escucha(plays)
        if not r:
            continue
        ts = r[0]
        if any(abs(t - ts) <= VENTANA for t in de_un_artista[kd]):
            continue  # es el disco de un artista, con invitados
        if len({p[2] for p in plays if ts <= p[0] < ts + VENTANA}) >= MIN_ARTISTAS_VARIOS:
            anotar(None, kd, VARIOS, plays, *r)
    return sorted(out, key=lambda d: d["ts"])


def local(ts):
    return datetime.fromtimestamp(ts, TZ)


def ics(d):
    dia = local(d["ts"])
    texto = f"{d['canciones']} canciones, desde las {dia:%H:%M}"
    if d["antes"]:
        texto += f"\nPrimera canción suelta: {local(d['antes']):%d/%m/%Y}"
    ev = Event()
    ev.add("uid", d["uid"])
    ev.add("dtstamp", datetime.now(timezone.utc))
    ev.add("summary", f"{d['artista']} - {d['album']}")
    ev.add("dtstart", dia.date())
    ev.add("dtend", dia.date() + timedelta(days=1))
    ev.add("description", texto)
    ev.add("transp", "TRANSPARENT")
    cal = Calendar()
    cal.add("prodid", "-//dieta_sonora//calendario_escuchados//ES")
    cal.add("version", "2.0")
    cal.add_component(ev)
    return cal.to_ical()


class Radicale:
    def __init__(self):
        faltan = [v for v in ("RADICALE_URL", "RADICALE_USERNAME", "RADICALE_PW") if not os.getenv(v)]
        if faltan:
            raise SystemExit(f"✗ Faltan variables: {', '.join(faltan)}")
        usuario = os.environ["RADICALE_USERNAME"]
        # como en cal_to_estadisticas.py: vacía si RADICALE_URL ya lleva el usuario
        base = os.getenv("RADICALE_CALENDAR", "").rstrip("/")
        self.url = f"{os.environ['RADICALE_URL'].rstrip('/')}{base}/{CALENDARIO}/"
        self.http = requests.Session()
        self.http.auth = (usuario, os.environ["RADICALE_PW"])

    def crear_si_falta(self):
        r = self.http.request("PROPFIND", self.url, headers={"Depth": "0"}, timeout=30)
        if r.status_code != 404:
            r.raise_for_status()
            return
        cuerpo = ('<?xml version="1.0" encoding="utf-8"?>'
                  '<C:mkcalendar xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"'
                  ' xmlns:I="http://apple.com/ns/ical/"><D:set><D:prop>'
                  "<D:displayname>Discos escuchados</D:displayname>"
                  '<C:supported-calendar-component-set><C:comp name="VEVENT"/></C:supported-calendar-component-set>'
                  "<I:calendar-color>#e66100ff</I:calendar-color>"
                  "</D:prop></D:set></C:mkcalendar>")
        r = self.http.request("MKCALENDAR", self.url, data=cuerpo.encode(),
                              headers={"Content-Type": "application/xml; charset=utf-8"}, timeout=30)
        r.raise_for_status()
        print("Calendario «Discos escuchados» creado")

    def poner(self, d):
        r = self.http.put(f"{self.url}{d['uid']}.ics", data=ics(d),
                          headers={"Content-Type": "text/calendar; charset=utf-8"}, timeout=30)
        r.raise_for_status()


def main():
    p = argparse.ArgumentParser(description="Discos escuchados por primera vez → calendario de Radicale")
    p.add_argument("--dry-run", action="store_true", help="no escribe nada")
    p.add_argument("--rehacer", action="store_true", help="vuelve a escribir todos los discos")
    args = p.parse_args()

    discos = discos_escuchados(cargar_escuchas(LASTFM_DB))
    con = sqlite3.connect(f"file:{MUSIC_DB}?mode=ro" if args.dry_run else MUSIC_DB, uri=args.dry_run, timeout=60)
    if not args.dry_run:
        con.execute("CREATE TABLE IF NOT EXISTS calendario_escuchados (uid TEXT PRIMARY KEY, anadido TEXT NOT NULL)")
    hechos = set()
    if not args.rehacer and con.execute(
            "SELECT 1 FROM sqlite_master WHERE name = 'calendario_escuchados'").fetchone():
        hechos = {u for (u,) in con.execute("SELECT uid FROM calendario_escuchados")}
    nuevos = [d for d in discos if d["uid"] not in hechos]
    print(f"{len(discos)} discos escuchados, {len(nuevos)} por añadir")

    if args.dry_run:
        for d in nuevos:
            print(f"  {local(d['ts']):%Y-%m-%d}  {d['artista']} - {d['album']}  ({d['canciones']})")
        return 0
    if not nuevos:
        return 0

    radicale = Radicale()
    radicale.crear_si_falta()
    for i, d in enumerate(nuevos, 1):
        radicale.poner(d)
        with con:  # se apunta uno a uno: si se corta, la siguiente pasada sigue donde iba
            con.execute("INSERT OR REPLACE INTO calendario_escuchados VALUES (?, datetime('now'))", (d["uid"],))
        if len(nuevos) <= 50:
            print(f"  + {local(d['ts']):%Y-%m-%d}  {d['artista']} - {d['album']}")
        elif i % 500 == 0:
            print(f"  {i}/{len(nuevos)}")
    print(f"{len(nuevos)} discos añadidos")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (requests.RequestException, sqlite3.Error) as e:
        raise SystemExit(f"✗ {e}")
