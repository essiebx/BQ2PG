-- Migration: Create performance indexes for patent tables
-- Depends on: 001_create_tables.sql

-- Indexes for patents_simple
CREATE INDEX IF NOT EXISTS idx_simple_filing_date ON public.patents_simple(filing_date);
CREATE INDEX IF NOT EXISTS idx_simple_country ON public.patents_simple(country_code);

-- Indexes for patents_enhanced
CREATE INDEX IF NOT EXISTS idx_enhanced_filing_date ON public.patents_enhanced(filing_date);
CREATE INDEX IF NOT EXISTS idx_enhanced_country ON public.patents_enhanced(country_code);
CREATE INDEX IF NOT EXISTS idx_enhanced_publication_date ON public.patents_enhanced(publication_date);
CREATE INDEX IF NOT EXISTS idx_enhanced_cpc ON public.patents_enhanced USING GIN(cpc_codes);
CREATE INDEX IF NOT EXISTS idx_enhanced_inventors ON public.patents_enhanced USING GIN(inventors);

-- Indexes for patents_large
CREATE INDEX IF NOT EXISTS idx_large_filing_date ON public.patents_large(filing_date);
CREATE INDEX IF NOT EXISTS idx_large_country ON public.patents_large(country_code);
CREATE INDEX IF NOT EXISTS idx_large_cpc ON public.patents_large USING GIN(cpc_codes);
CREATE INDEX IF NOT EXISTS idx_large_inventors ON public.patents_large USING GIN(inventors);

-- Refresh planner statistics
ANALYZE public.patents_simple;
ANALYZE public.patents_enhanced;
ANALYZE public.patents_large;

-- Record migration
INSERT INTO public.schema_migrations (name, description, applied_at)
VALUES (
  '002_create_indexes',
  'Create B-tree and GIN indexes on patent tables',
  NOW()
)
ON CONFLICT (name) DO NOTHING;
