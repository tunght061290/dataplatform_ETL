# =============================================================================
# dataplatform_ETL — Backend multi-stage Dockerfile
# Targets:
#   - production (default): slim runtime image, non-root appuser, no compilers/pytest
#   - dev:                  adds pytest/dev deps for local development & CI
# =============================================================================

# ─── Stage 1: build Python wheels & fetch Oracle client artifacts ────────────
FROM python:3.12-slim AS builder

WORKDIR /build

RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
        libpq-dev \
        libldap2-dev \
        libsasl2-dev \
        curl \
        unzip \
        ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Oracle Instant Client 19 BASIC (full charset support incl. VN8VN3 for Oracle 11g→23ai)
RUN mkdir -p /opt/oracle/jdbc \
    && cd /opt/oracle \
    && curl -fsSL -o ic.zip https://download.oracle.com/otn_software/linux/instantclient/1924000/instantclient-basic-linux.x64-19.24.0.0.0dbru.zip \
    && unzip -q ic.zip && rm ic.zip \
    && curl -fsSL -o /opt/oracle/jdbc/ojdbc8-21.11.0.0.jar \
        https://repo1.maven.org/maven2/com/oracle/database/jdbc/ojdbc8/21.11.0.0/ojdbc8-21.11.0.0.jar

# Build virtualenv with runtime dependencies only
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt

# ─── Stage 2: base runtime (shared by dev and production) ────────────────────
FROM python:3.12-slim AS base-runtime

ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HOME=/home/appuser

WORKDIR /app

# Runtime OS dependencies only (no build-essential / -dev headers / git)
RUN apt-get update && apt-get install -y --no-install-recommends \
        libpq5 \
        libsasl2-2 \
        postgresql-client \
        openssl \
        ca-certificates \
        gosu \
        default-jre-headless \
    && (apt-get install -y --no-install-recommends libldap-2.5-0 \
        || apt-get install -y --no-install-recommends libldap2) \
    && (apt-get install -y --no-install-recommends libaio1 \
        || apt-get install -y --no-install-recommends libaio1t64) \
    && ([ -f /usr/lib/x86_64-linux-gnu/libaio.so.1 ] \
        || ln -sf /usr/lib/x86_64-linux-gnu/libaio.so.1t64 /usr/lib/x86_64-linux-gnu/libaio.so.1) \
    && rm -rf /var/lib/apt/lists/* \
    && gosu nobody true

COPY --from=builder /opt/oracle /opt/oracle
RUN echo /opt/oracle/instantclient_19_24 > /etc/ld.so.conf.d/oracle-ic.conf \
    && ldconfig

COPY --from=builder /opt/venv /opt/venv

# Non-root application user (UID/GID 1000)
RUN groupadd --gid 1000 appuser \
    && useradd --uid 1000 --gid 1000 --create-home --shell /bin/bash appuser \
    && mkdir -p /app/keys /app/orchestration/logs /app/orchestration/artifacts /backups/postgres \
    && chown -R appuser:appuser /app /backups/postgres

# ─── Stage 3: dev target (pytest + dev tooling) ──────────────────────────────
FROM base-runtime AS dev

COPY requirements.txt requirements-dev.txt ./
RUN pip install --no-cache-dir -r requirements-dev.txt
COPY --chown=appuser:appuser . .
RUN chmod +x /app/entrypoint.sh \
    && chmod +x /app/scripts/dr/*.sh 2>/dev/null || true

ENTRYPOINT ["/app/entrypoint.sh"]
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--reload"]

# ─── Stage 4: production (default target) ────────────────────────────────────
FROM base-runtime AS production

COPY --chown=appuser:appuser alembic.ini entrypoint.sh ./
COPY --chown=appuser:appuser alembic ./alembic
COPY --chown=appuser:appuser app ./app
COPY --chown=appuser:appuser orchestration ./orchestration
COPY --chown=appuser:appuser scripts ./scripts

RUN chmod +x /app/entrypoint.sh \
    && chmod +x /app/scripts/dr/*.sh 2>/dev/null || true

ENTRYPOINT ["/app/entrypoint.sh"]
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "4", "--proxy-headers"]
