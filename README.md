# dieta_sonora

Parte de [tumtumpa](https://github.com/volteret4/tumtumpa-web). Dos herramientas sobre los
discos nuevos de los artistas que sigues:

**[Instalación](#instalación)** · **[Uso](#uso)** · [Documentación](https://volteret4.github.io/docs/proyectos/dieta_sonora/)

- **Lanzamientos**: una web con los discos pendientes de conseguir (desde tu calendario CalDAV),
  con reproductores de YouTube y Bandcamp, descarga por qBittorrent y aviso a Airsonic/Navidrome.
- **Estadísticas**: cuánto tarda cada disco desde que sale hasta que lo consigues y lo escuchas.

Hay una [versión pública para el navegador](https://volteret4.github.io/tumtumpa-web/dieta-sonora/)
que trae los discos de tu cuenta de Muspy.

## Cómo funciona

Los lanzamientos viven en un calendario de Radicale: un evento de día completo por disco
(`Artista - Disco`) y una tarea por disco con `DTSTART` = cuándo lo conseguiste y
`COMPLETED` = cuándo lo escuchaste. Los scripts del repo
[Scripts](https://github.com/volteret4/Scripts/tree/main/Musica/discos-nuevos) llenan ese
calendario desde Muspy y marcan lo escuchado desde Last.fm.

## Instalación

Con el instalador de tumtumpa (módulo `dieta_sonora`), o a mano:

```bash
cp .env.example .env
```

Rellena `.env` (o usa el panel ⚙ de la web) y levanta el servicio con el `docker-compose.yml`
de tumtumpa. Las rutas de tu NAS se montan como volúmenes en `/music/...`; ningún valor de
este repo apunta a una instalación concreta.

Tarea diaria: `docker exec dieta-sonora bash main.sh`.

## Uso

- **Versión pública:** <https://volteret4.github.io/tumtumpa-web/dieta-sonora/>, con los discos de tu cuenta de Muspy guardados en tu navegador.
- **En tu servidor:** la web de lanzamientos está en el puerto 5010 y las estadísticas, en el 8768. Se actualizan cada noche; para hacerlo ahora:

```bash
docker compose exec dieta-sonora bash main.sh
```

## Discos al calendario

Dos scripts de `tools/` llevan los discos a tu calendario, en Radicale, en Google o en los dos (`CALENDAR_BACKENDS=radicale,google`):

- `add_release_calendar.py` pone cada lanzamiento de tu feed de Muspy como un evento de día completo («💿 Artista - Disco», «🎤» si es EP o single). No repite los que ya están y borra duplicados.
- `discos_escuchados_calendario.py` marca como hechas las tareas «Artista - Disco» que ya has escuchado según Last.fm. En Google las tareas viven en Google Tasks, porque Google Calendar no tiene tareas.

Lánzalos a diario con cron, o el segundo desde el botón de la web.

### Usar un calendario tuyo de Google

1. Crea un calendario aparte en Google Calendar (por ejemplo «Discos») para no mezclarlo con el principal.
2. En [Google Cloud](https://console.cloud.google.com/): crea un proyecto y activa **Google Calendar API** (y **Google Tasks API** si quieres los discos escuchados).
3. Elige credenciales:
   - **Cuenta de servicio** (solo calendario, sin autorizar nada): descarga su JSON y comparte tu calendario «Discos» con el correo de la cuenta, con permiso «Hacer cambios en eventos».
   - **Cliente OAuth, tipo «App de escritorio»** (calendario y Tasks): descarga su JSON y autoriza una vez en un equipo con navegador:

     ```bash
     python3 tools/calendario.py autorizar
     ```

     Se crea `tools/google_token.json`. Si los scripts corren en un servidor sin navegador, copia ahí ese fichero.
4. En `.env`: `CALENDAR_BACKENDS=google` (o `radicale,google`), `GOOGLE_CREDENTIALS_FILE` con la ruta al JSON y el id del calendario y de la lista:

   ```bash
   python3 tools/calendario.py calendarios
   ```

   ```bash
   python3 tools/calendario.py listas
   ```

   Con cuenta de servicio, `calendarios` no muestra el tuyo aunque esté compartido: copia el id de Google Calendar → Configuración del calendario → «Integrar el calendario» → «ID del calendario».

Los JSON de credenciales y el token no van a git (`.gitignore` ignora `*.json`).

### Con Docker Compose

```bash
git clone https://github.com/volteret4/dieta_sonora.git && cd dieta_sonora && cp .env.example .env
```

Rellena `.env` (credenciales y carpetas de tu equipo) y arranca:

```bash
docker compose up -d --build
```

Se abre en <http://localhost:5010>.

Los datos que genera (bases, cachés) se quedan en esta misma carpeta, fuera de git.

## Actualizaciones automáticas

El `docker-compose.yml` trae su propia [Ofelia](https://github.com/mcuadros/ofelia), que lanza dentro del contenedor los mismos trabajos y a las mismas horas que en tumtumpa (formato con segundos: `seg min hora día mes día-semana`, hora de `TZ`, por defecto Europe/Madrid):

| Trabajo | Cuándo | Qué lanza |
|---|---|---|
| `dieta-sonora-daily` | `0 0 1 * * *` | `bash main.sh` |
| `dieta-sonora-stats-daily` | `0 15 1 * * *` | `bash main.sh` |
| `dieta-sonora-stats-genres` | `0 15 4 * * 0` | `python3 extraer_estadisticas.py` |
| `dieta-sonora-stats-scrobble-years` | `0 45 1 * * *` | `python3 enrich_scrobble_years.py --limit 2000` |
| `dieta-sonora-stats-escuchados` | `0 45 0 * * *` | `python3 calendario_escuchados.py` (calendario «Discos escuchados» de Radicale: cada disco, el día de su primera escucha) |

Para cambiar una hora, edita su etiqueta `ofelia.job-exec.<trabajo>.schedule` en `docker-compose.yml` y vuelve a hacer `docker compose up -d`. Para lanzarlo a mano: `docker compose exec <servicio> <orden>`. Para no tener actualizaciones automáticas: `docker compose stop ofelia`.

Esta Ofelia solo ve los contenedores de este repo (etiqueta `tumtumpa.ofelia`), así que puedes tener varios módulos instalados por separado sin que se pisen. Necesita el socket de Docker en solo lectura.
