-- Idempotent migration to create schema migration tracking and patent tables
CREATE SCHEMA IF NOT EXISTS public;

CREATE TABLE IF NOT EXISTS public.schema_migrations (
  name TEXT PRIMARY KEY,
  description TEXT,
  applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS public.patents_simple (
  publication_number TEXT PRIMARY KEY,
  application_number TEXT,
  country_code VARCHAR(10),
  filing_date DATE,
  loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS public.patents_enhanced (
  publication_number TEXT PRIMARY KEY,
  application_number TEXT,
  country_code VARCHAR(10),
  kind_code VARCHAR(10),
  filing_date DATE,
  publication_date DATE,
  grant_date DATE,
  title TEXT,
  abstract TEXT,
  assignee TEXT,
  inventors JSONB,
  cpc_codes JSONB,
  loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS public.patents_large (
  publication_number TEXT PRIMARY KEY,
  application_number TEXT,
  country_code VARCHAR(10),
  kind_code VARCHAR(10),
  filing_date DATE,
  publication_date DATE,
  grant_date DATE,
  title TEXT,
  abstract TEXT,
  assignee TEXT,
  inventors JSONB,
  cpc_codes JSONB,
  loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO public.schema_migrations (name, description)
VALUES ('001_create_tables', 'Create patent tables and schema_migrations tracking')
ON CONFLICT (name) DO NOTHING;
