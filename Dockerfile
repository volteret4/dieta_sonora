FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .
# main.sh (lo lanza Ofelia con el usuario 1000 de docker-compose) copia ahí
# resumen_flacs.html; si es de root, «cp: Permission denied» y el job falla.
RUN touch index.html && chown 1000:1000 index.html

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

EXPOSE 5001

CMD ["gunicorn", "-b", "0.0.0.0:5001", "--timeout", "600", "app:app"]
