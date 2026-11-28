#!/bin/bash
# backend/entrypoint.sh — chạy trước mọi service backend (app-api, dagster-daemon, dagster-webserver)
set -e

echo "🚀 Starting backend service..."

# ─── 1. Wait for PostgreSQL ──────────────────────────────────────────────
echo "⏳ Waiting for PostgreSQL..."
ATTEMPTS=0
MAX_ATTEMPTS=30
until pg_isready -h "${POSTGRES_HOST:-postgres}" -p "${POSTGRES_PORT:-5432}" -U "${POSTGRES_USER:-root}" >/dev/null 2>&1; do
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

# ─── 3. Alembic migration + admin seed — CHỈ cho app-api ─────────────────
# Phân biệt qua SERVICE_NAME (set trong docker-compose env) HOẶC command argv
if [ "${SERVICE_NAME:-}" = "app-api" ] || [ "$1" = "uvicorn" ]; then
  if [ -f alembic.ini ]; then
    echo "📦 Running Alembic migrations..."
    alembic upgrade head
    echo "✅ Migrations complete"
  else
    echo "⚠️  alembic.ini not found — skip migration (chưa setup ở phase này)"
  fi

  if [ -f scripts/seed-admin-user.py ]; then
    echo "👤 Seeding admin user (idempotent)..."
    python scripts/seed-admin-user.py
  else
    echo "⚠️  scripts/seed-admin-user.py not found — skip seed (chưa setup ở phase này)"
  fi

  # Mig 059 — Transform Subjects (Chuyên đề). Idempotent; safe to re-run.
fi

# ─── 4. Exec the actual command ───────────────────────────────────────────
echo "🎬 Starting: $@"
exec "$@"
