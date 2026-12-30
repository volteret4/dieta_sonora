"""Lectura de lastfm_stats.db, la base de scrobbles que otro servicio escribe.

La base está en WAL y su volumen se monta :ro. Abrirla con immutable=1 y dejar
la conexión abierta no vale: SQLite no bloquea ni mira el WAL, y si scrobbles
hace un checkpoint entretanto mezcla páginas viejas y nuevas ("database disk
image is malformed"), aunque la base esté sana.

abrir_copia() saca una copia coherente en memoria (~16 MB) y trabaja sobre ella.
"""
import sqlite3
import time

INTENTOS = 5
ESPERA_S = 5


def _copiar(ruta: str, opciones: str) -> sqlite3.Connection:
    copia = sqlite3.connect(":memory:")
    try:
        origen = sqlite3.connect(f"file:{ruta}?mode=ro{opciones}", uri=True, timeout=60)
        try:
            origen.backup(copia)  # de una vez: una sola transacción de lectura
        finally:
            origen.close()
        estado = copia.execute("PRAGMA quick_check(1)").fetchone()[0]
        if estado != "ok":
            raise sqlite3.DatabaseError(f"{ruta}: copia incoherente ({estado})")
    except BaseException:
        copia.close()
        raise
    return copia


def abrir_copia(ruta: str) -> sqlite3.Connection:
    """Conexión a una copia en memoria de la base. Si tras INTENTOS sigue sin
    poder leerse (base dañada de verdad), lanza el sqlite3.DatabaseError."""
    for intento in range(1, INTENTOS + 1):
        try:
            try:
                return _copiar(ruta, "")
            except sqlite3.OperationalError as e:
                if "unable to open" not in str(e):
                    raise
                # Sin -shm no hay ningún escritor y en un volumen :ro no se
                # puede crear: immutable=1 vale para lo que dura la copia. Si
                # justo empieza a escribir alguien, lo detecta quick_check.
                return _copiar(ruta, "&immutable=1")
        except sqlite3.DatabaseError:
            if intento == INTENTOS:
                raise
            time.sleep(ESPERA_S)
