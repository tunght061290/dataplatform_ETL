-- ═══════════════════════════════════════════════════════════════════════════
-- INIT DATABASES (Production) — run once when PostgreSQL initializes
-- (mounted at /docker-entrypoint-initdb.d/01-init.sql).
-- ═══════════════════════════════════════════════════════════════════════════

CREATE DATABASE dataplatform;       -- platform metadata: users, connections, pipelines, runs, audit
CREATE DATABASE dagster_storage;    -- Dagster runs, events, schedules, sensors

\connect dataplatform
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE SCHEMA IF NOT EXISTS catalog;
