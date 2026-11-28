-- ═══════════════════════════════════════════════════════════════════════════
-- INIT DATABASES — run once when the PostgreSQL container initialises
-- (mounted at /docker-entrypoint-initdb.d/01-init.sql).
-- ═══════════════════════════════════════════════════════════════════════════

CREATE DATABASE dataplatform;       -- platform metadata: users, connections, pipelines, runs, audit
CREATE DATABASE dagster_storage;    -- Dagster runs, events, schedules, sensors
CREATE DATABASE dataplatform_test;  -- pytest only (the suite refuses any DB not ending in _test)

\connect dataplatform
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE SCHEMA IF NOT EXISTS catalog;

\connect dataplatform_test
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE EXTENSION IF NOT EXISTS pgcrypto;
