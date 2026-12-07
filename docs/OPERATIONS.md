# Operations Notes

## Local API

```bash
uvicorn temporal_awareness.api:create_app --factory --host 127.0.0.1 --port 8000
```

Open:

- http://127.0.0.1:8000/docs
- http://127.0.0.1:8000/dashboard
- http://127.0.0.1:8000/timeline

## Docker

```bash
docker compose up --build
```

## Local LLM
Set the llama.cpp endpoint server-side only:

```powershell
$env:TA_LLM_BASE_URL="http://127.0.0.1:8080/v1"
$env:TA_LLM_MODEL="local"
```

Request-level `base_url` override is intentionally disabled.

## Incident workspace operation

Create workspaces, incidents and streams before ingestion in controlled deployments. Set:

```powershell
$env:TA_STRICT_STREAM_REGISTRY="1"
```

This rejects an unknown `stream_id` instead of attaching it to the compatibility incident. Existing databases are migrated automatically; back up the SQLite file before first v4.4 startup.

Use `GET /incidents/{incident_id}/runtime` for the incident overview and `GET /incidents/{incident_id}/domains` to detect differences between the pinned incident package copy and globally loaded packages. Drift does not rewrite the incident.

Ownership and source provenance are operational metadata. External authorization, signed source claims and multi-tenant enforcement must be implemented at the deployment boundary.
