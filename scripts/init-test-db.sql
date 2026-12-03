-- ═══════════════════════════════════════════════════════════════════════════
-- INIT TEST DATABASE (Development / CI only — via docker-compose.dev.yml)
-- ═══════════════════════════════════════════════════════════════════════════

CREATE DATABASE dataplatform_test;

\connect dataplatform_test
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE EXTENSION IF NOT EXISTS pgcrypto;
