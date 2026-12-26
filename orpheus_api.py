"""Acceso común a la API de Orpheus (ajax.php) con reintentos ante 429 y 5xx.

Orpheus limita las peticiones a su API y responde 429 (con Retry-After, ~45 s)
un rato si se pasa. main.sh encadena top_semana.py y buscar_nuevos.py, y los
dos acababan chocando con el límite:
- del 2026-11-20 al 12-03, la primera llamada de buscar_nuevos.py daba 429
  todas las noches y no se buscaba nada;
- el 2026-12-08, top_semana.py recibió 429 en action=torrentgroup.
Por eso todas las llamadas pasan por orpheus_get(), que espera y reintenta.

También reintenta los 5xx, que son fallos pasajeros de su servidor: el
2026-12-21 un único 500 en action=index dejó a buscar_nuevos.py sin buscar nada.
"""

import os
import time

import requests

BASE_URL = "https://orpheus.network/ajax.php"

ORPHEUS_429_INTENTOS = int(os.getenv("ORPHEUS_429_INTENTOS", "4"))
ORPHEUS_429_ESPERA = int(os.getenv("ORPHEUS_429_ESPERA", "30"))  # s, sin Retry-After
ORPHEUS_5XX_INTENTOS = int(os.getenv("ORPHEUS_5XX_INTENTOS", "4"))
ORPHEUS_5XX_ESPERA = int(os.getenv("ORPHEUS_5XX_ESPERA", "20"))  # s, por nº de intento
# Tope de espera por 5xx en todo el proceso: con Orpheus caído no tiene sentido
# esperar en cada uno de los álbumes.
ORPHEUS_5XX_ESPERA_MAX = int(os.getenv("ORPHEUS_5XX_ESPERA_MAX", "300"))

_espera_5xx = 0  # s ya esperados por 5xx


def orpheus_get(params, timeout=10):
    """GET a la API de Orpheus, reintentando si responde 429 o 5xx.

    Devuelve la última respuesta (puede seguir siendo 429 o 5xx si se agotan
    los intentos); las excepciones de red se propagan como con requests.get.
    """
    global _espera_5xx
    # La clave se lee en cada llamada: load_sops_env() puede ejecutarse
    # después de importar este módulo.
    headers = {"Authorization": os.getenv("ORPHEUS_APIKEY")}
    n_429 = n_5xx = 0
    while True:
        r = requests.get(BASE_URL, headers=headers, params=params, timeout=timeout)
        if r.status_code == 429:
            n_429 += 1
            if n_429 >= ORPHEUS_429_INTENTOS:
                return r
            try:
                espera = int(r.headers.get("Retry-After", ""))
            except ValueError:
                espera = ORPHEUS_429_ESPERA * n_429
            print(f" ⏳ Orpheus 429 (límite de peticiones), reintento {n_429}/{ORPHEUS_429_INTENTOS - 1} en {espera} s")
        elif r.status_code >= 500:
            n_5xx += 1
            espera = ORPHEUS_5XX_ESPERA * n_5xx
            if n_5xx >= ORPHEUS_5XX_INTENTOS or _espera_5xx + espera > ORPHEUS_5XX_ESPERA_MAX:
                return r
            _espera_5xx += espera
            print(f" ⏳ Orpheus {r.status_code} (servidor), reintento {n_5xx}/{ORPHEUS_5XX_INTENTOS - 1} en {espera} s")
        else:
            return r
        time.sleep(espera)
