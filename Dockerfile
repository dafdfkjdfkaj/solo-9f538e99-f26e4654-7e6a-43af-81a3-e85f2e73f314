FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

RUN useradd --create-home --uid 1000 ops \
    && mkdir -p /data \
    && chown -R ops:ops /app /data \
    && chmod 0775 /data
USER ops

# Published rounds and the served /metrics snapshot are journaled below
# OPS_DATA_DIR; mount a persistent volume there so a restart restores state.
ENV OPS_DATA_DIR=/data
VOLUME ["/data"]

EXPOSE 8080 9101

CMD ["gunicorn", "--bind", "0.0.0.0:8080", "--workers", "1", "--threads", "8", "--timeout", "120", "app.ops_web:create_app()"]
