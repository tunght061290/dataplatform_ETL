#!/bin/bash
# backend/entrypoint.sh — runs before every backend service (api, worker, dagster)
set -e

# ─── 0. Drop root privileges cleanly after fixing mounted volume ownership ──
if [ "$(id -u)" = "0" ]; then
  mkdir -p /app/keys /app/orchestration/logs /app/orchestration/artifacts
  chown -R appuser:appuser /app/keys /app/orchestration/logs /app/orchestration/artifacts 2>/dev/null || true
  if [ -d /backups/postgres ]; then
    chown -R appuser:appuser /backups/postgres 2>/dev/null || true
  fi
  exec gosu appuser "$0" "$@"
fi

echo "🚀 Starting backend service (uid=$(id -u))..."

# ─── 1. Wait for PostgreSQL ──────────────────────────────────────────────
echo "⏳ Waiting for PostgreSQL..."
ATTEMPTS=0
MAX_ATTEMPTS=30
until pg_isready -h "${POSTGRES_HOST:-postgres}" -p "${POSTGRES_PORT:-5432}" -U "${POSTGRES_USER:-etl_admin}" >/dev/null 2>&1; do
  ATTEMPTS=$((ATTEMPTS + 1))
  if [ "$ATTEMPTS" -ge "$MAX_ATTEMPTS" ]; then
    echo "❌ PostgreSQL not ready after $((MAX_ATTEMPTS * 2))s — abort."
    exit 1
  fi
  echo "  PostgreSQL not ready, sleep 2s (attempt $ATTEMPTS/$MAX_ATTEMPTS)..."
  sleep 2
done
echo "✅ PostgreSQL ready"

# ─── 2. Generate JWT RSA 2048 keys if missing ────────────────────────────
if [ ! -f /app/keys/private.pem ]; then
  echo "🔑 Generating JWT RSA 2048 key pair..."
  mkdir -p /app/keys
  openssl genrsa -out /app/keys/private.pem 2048
  openssl rsa -in /app/keys/private.pem -pubout -out /app/keys/public.pem
  chmod 600 /app/keys/private.pem
  echo "✅ JWT keys generated at /app/keys/"
fi

# ─── 3. Alembic migration + admin seed — ONLY for app-api ────────────────
if [ "${SERVICE_NAME:-}" = "app-api" ] || [ "$1" = "uvicorn" ]; then
  if [ -f alembic.ini ]; then
    echo "📦 Running Alembic migrations..."
    alembic upgrade head
    echo "✅ Migrations complete"
  else
    echo "⚠️  alembic.ini not found — skip migration"
  fi

  if [ -f scripts/seed-admin-user.py ]; then
    echo "👤 Seeding admin user (idempotent)..."
    python scripts/seed-admin-user.py
  fi
fi

# ─── 4. Exec the actual command ───────────────────────────────────────────
echo "🎬 Starting: $*"
exec "$@"
