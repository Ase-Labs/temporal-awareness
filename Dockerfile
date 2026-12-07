FROM python:3.11-slim

LABEL org.opencontainers.image.title="Ase Labs Temporal Awareness" \
      org.opencontainers.image.vendor="Ase Labs" \
      org.opencontainers.image.version="4.4.1" \
      org.opencontainers.image.description="Temporal Incident Intelligence — Public Demo"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TA_ENV=production \
    TA_DB_PATH=/app/data/temporal_awareness.db \
    TA_REQUIRE_API_KEY=1 \
    TA_ENABLE_RBAC=1 \
    TA_REQUIRE_TENANT=0

WORKDIR /app
COPY . /app
RUN addgroup --system ta && adduser --system --ingroup ta --home /app ta \
    && pip install --no-cache-dir -e . fastapi uvicorn \
    && chown -R ta:ta /app
USER ta
EXPOSE 8000
CMD ["uvicorn", "temporal_awareness.api:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
