"""Acceso común a la API de Orpheus (ajax.php) con reintentos ante 429.

Orpheus limita las peticiones a su API y responde 429 (con Retry-After, ~45 s)
un rato si se pasa. main.sh encadena top_semana.py y buscar_nuevos.py, y los
dos acababan chocando con el límite:
- del 2026-11-20 al 12-03, la primera llamada de buscar_nuevos.py daba 429
  todas las noches y no se buscaba nada;
- el 2026-12-08, top_semana.py recibió 429 en action=torrentgroup.
Por eso todas las llamadas pasan por orpheus_get(), que espera y reintenta.
"""

import os
import time

import requests

BASE_URL = "https://orpheus.network/ajax.php"

ORPHEUS_429_INTENTOS = int(os.getenv("ORPHEUS_429_INTENTOS", "4"))
ORPHEUS_429_ESPERA = int(os.getenv("ORPHEUS_429_ESPERA", "30"))  # s, sin Retry-After


def orpheus_get(params, timeout=10):
    """GET a la API de Orpheus, reintentando si responde 429.

    Devuelve la última respuesta (puede seguir siendo 429 si se agotan los
    intentos); las excepciones de red se propagan como con requests.get.
    """
    # La clave se lee en cada llamada: load_sops_env() puede ejecutarse
    # después de importar este módulo.
    headers = {"Authorization": os.getenv("ORPHEUS_APIKEY")}
    for intento in range(1, ORPHEUS_429_INTENTOS + 1):
        r = requests.get(BASE_URL, headers=headers, params=params, timeout=timeout)
        if r.status_code != 429 or intento == ORPHEUS_429_INTENTOS:
            return r
        try:
            espera = int(r.headers.get("Retry-After", ""))
        except ValueError:
            espera = ORPHEUS_429_ESPERA * intento
        print(f" ⏳ Orpheus 429 (límite de peticiones), reintento {intento}/{ORPHEUS_429_INTENTOS - 1} en {espera} s")
        time.sleep(espera)
