FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    API_HOST=0.0.0.0 \
    API_PORT=5000

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY api/ api/
COPY frontend/ frontend/
COPY src/ src/
COPY sql/ sql/

RUN mkdir -p /app/checkpoints /app/dlq && chmod -R 777 /app/checkpoints /app/dlq

EXPOSE 5000 7860

CMD ["sh", "-c", "gunicorn --bind 0.0.0.0:${PORT:-${API_PORT:-5000}} --workers 1 --threads 4 --timeout 120 api.server:app"]
