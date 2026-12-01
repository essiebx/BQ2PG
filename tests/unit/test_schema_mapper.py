"""Unit tests for schema mapping and DDL generation."""

from types import SimpleNamespace
import pytest

from src.schema_mapper import (
    generate_create_table_from_bq_schema,
    generate_create_table_sql,
    generate_extraction_query,
    map_bq_type_to_pg,
    validate_pg_identifier,
)


class TestSchemaMapper:
    def test_validate_pg_identifier_valid_and_invalid(self):
        assert validate_pg_identifier("patents_2026") == "patents_2026"
        with pytest.raises(ValueError):
            validate_pg_identifier("patents; DROP TABLE users")
        with pytest.raises(ValueError):
            validate_pg_identifier("123invalid")

    def test_create_table_does_not_drop_by_default(self):
        sql = generate_create_table_sql("patents")
        assert "DROP TABLE" not in sql
        assert 'CREATE TABLE IF NOT EXISTS "patents"' in sql

    def test_create_table_drops_only_when_explicit(self):
        sql = generate_create_table_sql("patents", drop_if_exists=True)
        assert 'DROP TABLE IF EXISTS "patents" CASCADE;' in sql

    def test_map_bq_types(self):
        assert map_bq_type_to_pg("STRING") == "TEXT"
        assert map_bq_type_to_pg("INT64") == "BIGINT"
        assert map_bq_type_to_pg("FLOAT64") == "DOUBLE PRECISION"
        assert map_bq_type_to_pg("BOOL") == "BOOLEAN"
        assert map_bq_type_to_pg("TIMESTAMP") == "TIMESTAMPTZ"
        assert map_bq_type_to_pg("STRING", mode="REPEATED") == "TEXT[]"
        assert map_bq_type_to_pg("RECORD", mode="REPEATED") == "JSONB"

    def test_dynamic_schema_ddl(self):
        schema = [
            SimpleNamespace(name="id", field_type="INT64", mode="REQUIRED"),
            SimpleNamespace(name="tags", field_type="STRING", mode="REPEATED"),
            SimpleNamespace(name="payload", field_type="RECORD", mode="NULLABLE"),
        ]
        ddl = generate_create_table_from_bq_schema(
            "custom_events", schema, primary_key="id", drop_if_exists=False
        )
        assert "DROP TABLE" not in ddl
        assert 'CREATE TABLE IF NOT EXISTS "custom_events"' in ddl
        assert '"id" BIGINT PRIMARY KEY' in ddl
        assert '"tags" TEXT[]' in ddl
        assert '"payload" JSONB' in ddl
        assert '"loaded_at" TIMESTAMP DEFAULT CURRENT_TIMESTAMP' in ddl

    def test_generate_extraction_query_rejects_bad_inputs(self):
        query = generate_extraction_query(limit=100, year=2024)
        assert "LIMIT 100" in query
        with pytest.raises(ValueError):
            generate_extraction_query(limit=-5)
