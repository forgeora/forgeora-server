# server-app (FastAPI)

## Setup (local)
```bash
cd server-app
python3 -m venv venv
source venv/bin/activate
pip install -r requirement.txt
```

## Run (dev / local)
```bash
uvicorn app.main:create_app --factory --host 0.0.0.0 --port 8000 --reload
```

## Run (production)
```bash
gunicorn -k uvicorn.workers.UvicornWorker app.main:create_app --factory \
  --bind 0.0.0.0:8000 --workers 2 --threads 2 --timeout 60 --log-level info
```

## Health
- `GET /healthz`
- `GET /readyz`

## API
### Ping
- `GET /api/ping`

### Convert PDF -> DOCX (Linux LibreOffice)
- `POST /api/convert/pdf-to-docx`
- Requires `soffice` (LibreOffice) available in PATH on the server.

## Environment
A sample `.env` is included.

# forgeora-server
# forgeora-server
