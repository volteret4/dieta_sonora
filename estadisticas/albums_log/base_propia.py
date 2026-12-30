"""
Lo que ya saben las bases propias de un disco (music-fuzzy, discografia_gaps, sellos, Navidrome,
lastfm_explorer...), a través del catálogo de mb_proxy. Se mira SIEMPRE antes que MusicBrainz.
"""
import os
from typing import Optional

import requests

_URL = os.environ.get("MB_BASE_URL", "http://127.0.0.1:8800/ws/2").rsplit("/ws/2", 1)[0] + "/local/disco"
_sesion = requests.Session()
_sesion.headers["User-Agent"] = "dieta-sonora-stats/1.0"
_memoria: dict = {}
fallos = 0   # consultas que el proxy no contestó


def disco(artista: str, titulo: str) -> dict:
    """La ficha del disco, o solo {"query": {"limpio": título sin «[FLAC]», «(Remastered)»...}} si no está."""
    global fallos
    clave = (artista, titulo)
    if clave not in _memoria:
        try:
            r = _sesion.get(_URL, params={"artist": artista, "title": titulo}, timeout=20)
            if r.status_code not in (200, 404):
                raise requests.HTTPError(str(r.status_code))
            _memoria[clave] = r.json()
        except (requests.RequestException, ValueError):
            fallos += 1
            if fallos == 3:
                print("  ⚠️  mb_proxy no contesta: no se pueden mirar las bases propias")
            return {"query": {"limpio": titulo}}
    return _memoria[clave]


def limpio(artista: str, titulo: str) -> str:
    return disco(artista, titulo).get("query", {}).get("limpio") or titulo


def anio(artista: str, titulo: str) -> Optional[int]:
    return disco(artista, titulo).get("year")
