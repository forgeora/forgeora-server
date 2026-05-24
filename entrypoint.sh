#!/bin/sh
set -eu

# If APP_PORT is set, use it; otherwise default to 8000
PORT="${APP_PORT:-8000}"
HOST="${APP_HOST:-0.0.0.0}"
WORKERS="${WEB_CONCURRENCY:-2}"

# Gunicorn config for production
exec gunicorn \
  -k uvicorn.workers.UvicornWorker \
  app.main:create_app \
  --factory \
  --bind "${HOST}:${PORT}" \
  --workers "${WORKERS}" \
  --threads "${GUNICORN_THREADS:-2}" \
  --timeout "${GUNICORN_TIMEOUT:-60}" \
  --log-level "${LOG_LEVEL:-info}"

