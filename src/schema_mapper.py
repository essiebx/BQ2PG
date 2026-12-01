# src/schema_mapper.py
"""
Schema mapping and query generation for BigQuery-to-PostgreSQL migrations.
"""

import re
from typing import Any, Iterable, Optional

PG_IDENTIFIER_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,62}$")

_BQ_TO_PG_SCALAR_MAP = {
    "STRING": "TEXT",
    "BYTES": "BYTEA",
    "INTEGER": "BIGINT",
    "INT64": "BIGINT",
    "FLOAT": "DOUBLE PRECISION",
    "FLOAT64": "DOUBLE PRECISION",
    "NUMERIC": "NUMERIC",
    "BIGNUMERIC": "NUMERIC",
    "BOOLEAN": "BOOLEAN",
    "BOOL": "BOOLEAN",
    "DATE": "DATE",
    "DATETIME": "TIMESTAMP",
    "TIME": "TIME",
    "TIMESTAMP": "TIMESTAMPTZ",
    "JSON": "JSONB",
    "RECORD": "JSONB",
    "STRUCT": "JSONB",
    "GEOGRAPHY": "TEXT",
}


def validate_pg_identifier(name: str) -> str:
    """Validate and return a safe PostgreSQL identifier."""
    if not name or not PG_IDENTIFIER_RE.match(str(name)):
        raise ValueError(f"Invalid PostgreSQL identifier: {name}")
    return str(name)


def map_bq_type_to_pg(field_type: str, mode: str = "NULLABLE") -> str:
    """Map a BigQuery field type and mode to a PostgreSQL column type."""
    normalized_type = (field_type or "STRING").upper()
    normalized_mode = (mode or "NULLABLE").upper()

    if normalized_mode == "REPEATED":
        if normalized_type in ("RECORD", "STRUCT", "JSON"):
            return "JSONB"
        scalar_pg = _BQ_TO_PG_SCALAR_MAP.get(normalized_type, "TEXT")
        return f"{scalar_pg}[]"

    return _BQ_TO_PG_SCALAR_MAP.get(normalized_type, "TEXT")


def generate_extraction_query(
    limit: Optional[int] = None,
    year: Optional[int] = None,
    recent_days: Optional[int] = None,
) -> str:
    """
    Generate BigQuery SQL for extracting patents data.

    Args:
        limit: Maximum rows to extract
        year: Filter by filing year
        recent_days: Get patents from last N days
    """
    query = """
    SELECT
        -- Basic identifiers
        publication_number,
        application_number,
        country_code,
        kind_code,
        family_id,

        -- Extract English title
        COALESCE(
            (SELECT text
             FROM UNNEST(title_localized)
             WHERE language = 'en'
             LIMIT 1),
            (SELECT text
             FROM UNNEST(title_localized)
             LIMIT 1),
            ''
        ) as title_english,

        -- Parse dates from YYYYMMDD format
        CASE
            WHEN filing_date IS NOT NULL AND filing_date > 18000101
            THEN PARSE_DATE('%Y%m%d', CAST(filing_date AS STRING))
            ELSE NULL
        END as filing_date,

        CASE
            WHEN publication_date IS NOT NULL AND publication_date > 18000101
            THEN PARSE_DATE('%Y%m%d', CAST(publication_date AS STRING))
            ELSE NULL
        END as publication_date,

        -- Inventor information
        ARRAY_LENGTH(inventor_harmonized) as inventor_count,
        ARRAY(
            SELECT name
            FROM UNNEST(inventor_harmonized)
            WHERE name IS NOT NULL
        ) as inventor_names,

        -- Assignee information
        ARRAY_LENGTH(assignee_harmonized) as assignee_count,
        ARRAY(
            SELECT name
            FROM UNNEST(assignee_harmonized)
            WHERE name IS NOT NULL
        ) as assignee_names,

        -- Classification codes
        ARRAY(
            SELECT DISTINCT code
            FROM UNNEST(cpc)
            WHERE code IS NOT NULL
            LIMIT 5
        ) as cpc_codes,

        -- Citation count
        ARRAY_LENGTH(citation) as citation_count,

        -- Other fields
        entity_status,
        art_unit

    FROM `patents-public-data.patents.publications`
    WHERE filing_date IS NOT NULL AND filing_date > 18000101
    """

    if year is not None:
        safe_year = int(year)
        query += (
            " AND EXTRACT(YEAR FROM PARSE_DATE('%Y%m%d', "
            f"CAST(filing_date AS STRING))) = {safe_year}"
        )

    if recent_days is not None:
        safe_days = int(recent_days)
        if safe_days < 1:
            raise ValueError("recent_days must be a positive integer")
        query += (
            " AND PARSE_DATE('%Y%m%d', CAST(filing_date AS STRING)) >= "
            f"DATE_SUB(CURRENT_DATE(), INTERVAL {safe_days} DAY)"
        )

    query += "\nORDER BY filing_date DESC"

    if limit is not None:
        safe_limit = int(limit)
        if safe_limit < 1:
            raise ValueError("limit must be a positive integer")
        query += f"\nLIMIT {safe_limit}"

    return query


def generate_create_table_sql(
    table_name: str = "patents", drop_if_exists: bool = False
) -> str:
    """
    Generate idempotent SQL to create the default patents table.

    Never drops existing tables unless drop_if_exists=True is explicitly passed.
    """
    safe_table = validate_pg_identifier(table_name)
    drop_stmt = f'DROP TABLE IF EXISTS "{safe_table}" CASCADE;\n\n' if drop_if_exists else ""

    return f"""
    {drop_stmt}CREATE TABLE IF NOT EXISTS "{safe_table}" (
        publication_number TEXT PRIMARY KEY,
        application_number TEXT,
        country_code VARCHAR(10),
        kind_code VARCHAR(10),
        family_id TEXT,
        title_english TEXT,
        filing_date DATE,
        publication_date DATE,
        inventor_count INTEGER,
        inventor_names TEXT[],
        assignee_count INTEGER,
        assignee_names TEXT[],
        cpc_codes TEXT[],
        citation_count INTEGER,
        entity_status TEXT,
        art_unit TEXT,
        loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );

    CREATE INDEX IF NOT EXISTS "idx_{safe_table}_filing_date" ON "{safe_table}"(filing_date);
    CREATE INDEX IF NOT EXISTS "idx_{safe_table}_country" ON "{safe_table}"(country_code);
    CREATE INDEX IF NOT EXISTS "idx_{safe_table}_inventor_names" ON "{safe_table}" USING GIN(
        inventor_names
    );
    CREATE INDEX IF NOT EXISTS "idx_{safe_table}_assignee_names" ON "{safe_table}" USING GIN(
        assignee_names
    );
    """


def generate_create_table_from_bq_schema(
    table_name: str,
    bq_schema: Iterable[Any],
    primary_key: Optional[str] = None,
    drop_if_exists: bool = False,
) -> str:
    """
    Generate PostgreSQL CREATE TABLE DDL dynamically from BigQuery SchemaFields.
    """
    safe_table = validate_pg_identifier(table_name)
    col_defs = []
    seen_cols = set()

    for field in bq_schema:
        if isinstance(field, dict):
            raw_name = field["name"]
            field_type = field.get("field_type") or field.get("type", "STRING")
            mode = field.get("mode", "NULLABLE")
        else:
            raw_name = field.name
            field_type = getattr(field, "field_type", "STRING")
            mode = getattr(field, "mode", "NULLABLE")

        col_name = validate_pg_identifier(raw_name)
        seen_cols.add(col_name)
        pg_type = map_bq_type_to_pg(field_type, mode)

        constraints = []
        if primary_key and col_name == primary_key:
            constraints.append("PRIMARY KEY")
        elif (mode or "").upper() == "REQUIRED":
            constraints.append("NOT NULL")

        constraint_sql = f" {' '.join(constraints)}" if constraints else ""
        col_defs.append(f'        "{col_name}" {pg_type}{constraint_sql}')

    if not col_defs:
        raise ValueError("Cannot generate table DDL from an empty BigQuery schema")

    if "loaded_at" not in seen_cols:
        col_defs.append('        "loaded_at" TIMESTAMP DEFAULT CURRENT_TIMESTAMP')

    drop_stmt = f'DROP TABLE IF EXISTS "{safe_table}" CASCADE;\n\n' if drop_if_exists else ""
    cols_sql = ",\n".join(col_defs)

    return f"""
    {drop_stmt}CREATE TABLE IF NOT EXISTS "{safe_table}" (
{cols_sql}
    );
    """
