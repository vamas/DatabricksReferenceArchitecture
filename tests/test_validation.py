"""
test_validation.py — Unit tests for spark_quick_start.orchestration.validation.

Coverage:
  - has_data
  - assert_no_dups
  - schema_to_primitive_map
  - compare_schemas_primitive_ignore_order
"""
from __future__ import annotations

from pathlib import Path
import sys

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# Ensure local src/ is importable in environments without editable installs.
repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

from spark_quick_start.orchestration.models import Constants
from spark_quick_start.orchestration.validation import (
    assert_no_dups,
    compare_schemas_primitive_ignore_order,
    has_data,
    schema_to_primitive_map,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def spark():
    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    return (
        SparkSession.builder
        .master("local[2]")
        .appName("test_validation")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .getOrCreate()
    )


# Schema reused across assert_no_dups tests.
_SCD_SCHEMA = StructType([
    StructField("scdRowKey", StringType()),
    StructField("scdVersion", IntegerType()),
    StructField("scdSourceSystem", StringType()),
    StructField("value", StringType()),
])


# ---------------------------------------------------------------------------
# TestHasData
# ---------------------------------------------------------------------------

class TestHasData:
    def test_non_empty_df_returns_true(self, spark):
        df = spark.createDataFrame([("a", 1)], ["col1", "col2"])
        assert has_data(df) is True

    def test_empty_df_returns_false(self, spark):
        schema = StructType([StructField("col1", StringType()), StructField("col2", IntegerType())])
        df = spark.createDataFrame([], schema)
        assert has_data(df) is False


# ---------------------------------------------------------------------------
# TestAssertNoDups
# ---------------------------------------------------------------------------

class TestAssertNoDups:
    def test_no_dups_passes(self, spark):
        data = [
            ("key1", 1, "sys_a", "v1"),
            ("key1", 2, "sys_a", "v2"),
            ("key2", 1, "sys_a", "v3"),
        ]
        df = spark.createDataFrame(data, _SCD_SCHEMA)
        # Should complete without raising
        assert_no_dups(df, "test_source", serverless=True)

    def test_dups_raises_value_error(self, spark):
        data = [
            ("key1", 1, "sys_a", "v1"),
            ("key1", 1, "sys_a", "v2"),  # duplicate key combo
        ]
        df = spark.createDataFrame(data, _SCD_SCHEMA)
        with pytest.raises(ValueError) as exc_info:
            assert_no_dups(df, "my_source_label", serverless=True)
        assert "my_source_label" in str(exc_info.value)

    def test_custom_key_columns_used(self, spark):
        schema = StructType([
            StructField("id", StringType()),
            StructField("name", StringType()),
        ])
        data = [("1", "Alice"), ("1", "Bob")]
        df = spark.createDataFrame(data, schema)
        with pytest.raises(ValueError):
            assert_no_dups(df, "id_source", key_columns=["id"], serverless=True)

    def test_dup_samples_in_error_message(self, spark):
        # Three rows with identical key columns — error message must include a sample dict repr
        data = [
            ("dup_key", 1, "sys_a", "v1"),
            ("dup_key", 1, "sys_a", "v2"),
            ("dup_key", 1, "sys_a", "v3"),
        ]
        df = spark.createDataFrame(data, _SCD_SCHEMA)
        with pytest.raises(ValueError) as exc_info:
            assert_no_dups(df, "sample_source", sample_n=5, serverless=True)
        # assert_no_dups calls r.asDict() and str()s each sample row
        error_text = str(exc_info.value)
        assert "dup_key" in error_text

    def test_empty_df_passes(self, spark):
        df = spark.createDataFrame([], _SCD_SCHEMA)
        # Should complete without raising
        assert_no_dups(df, "empty_source", serverless=True)


# ---------------------------------------------------------------------------
# TestSchemaToPrimitiveMap
# ---------------------------------------------------------------------------

class TestSchemaToPrimitiveMap:
    def test_string_field(self):
        schema = StructType([StructField("name", StringType())])
        result = schema_to_primitive_map(schema)
        assert result == {"name": "string"}

    def test_integer_field(self):
        schema = StructType([StructField("age", IntegerType())])
        result = schema_to_primitive_map(schema)
        assert result == {"age": "int"}

    def test_case_insensitive_default(self):
        schema = StructType([StructField("Name", StringType())])
        result = schema_to_primitive_map(schema, case_insensitive=True)
        assert "name" in result
        assert "Name" not in result

    def test_case_sensitive_flag(self):
        schema = StructType([StructField("Name", StringType())])
        result = schema_to_primitive_map(schema, case_insensitive=False)
        assert "Name" in result
        assert "name" not in result

    def test_duplicate_column_after_normalisation_raises(self):
        # "Name" and "name" collide when lowercased
        schema = StructType([
            StructField("Name", StringType()),
            StructField("name", IntegerType()),
        ])
        with pytest.raises(ValueError, match="Duplicate column"):
            schema_to_primitive_map(schema, case_insensitive=True)

    def test_complex_type_raises(self):
        nested = StructType([StructField("x", IntegerType())])
        schema = StructType([StructField("nested", nested)])
        with pytest.raises(ValueError):
            schema_to_primitive_map(schema)


# ---------------------------------------------------------------------------
# TestCompareSchemasIgnoreOrder
# ---------------------------------------------------------------------------

class TestCompareSchemasIgnoreOrder:
    def _make_schema(self, *fields):
        return StructType(list(fields))

    def test_identical_schemas_ok(self):
        schema = self._make_schema(
            StructField("id", IntegerType()),
            StructField("name", StringType()),
        )
        ok, report = compare_schemas_primitive_ignore_order(schema, schema)
        assert ok is True
        assert report["missing"] == []
        assert report["extra"] == []
        assert report["type_mismatches"] == []

    def test_different_order_ok(self):
        actual = self._make_schema(
            StructField("name", StringType()),
            StructField("id", IntegerType()),
        )
        expected = self._make_schema(
            StructField("id", IntegerType()),
            StructField("name", StringType()),
        )
        ok, report = compare_schemas_primitive_ignore_order(actual, expected)
        assert ok is True

    def test_missing_column_detected(self):
        actual = self._make_schema(StructField("id", IntegerType()))
        expected = self._make_schema(
            StructField("id", IntegerType()),
            StructField("name", StringType()),
        )
        ok, report = compare_schemas_primitive_ignore_order(actual, expected)
        assert ok is False
        assert "name" in report["missing"]

    def test_extra_column_detected(self):
        actual = self._make_schema(
            StructField("id", IntegerType()),
            StructField("extra_col", StringType()),
        )
        expected = self._make_schema(StructField("id", IntegerType()))
        ok, report = compare_schemas_primitive_ignore_order(actual, expected)
        assert ok is False
        assert "extra_col" in report["extra"]

    def test_type_mismatch_detected(self):
        actual = self._make_schema(StructField("id", IntegerType()))
        expected = self._make_schema(StructField("id", StringType()))
        ok, report = compare_schemas_primitive_ignore_order(actual, expected)
        assert ok is False
        assert len(report["type_mismatches"]) == 1
        mismatch = report["type_mismatches"][0]
        assert mismatch["column"] == "id"
        assert mismatch["actual"] == "int"
        assert mismatch["expected"] == "string"

    def test_case_insensitive_match(self):
        actual = self._make_schema(StructField("Name", StringType()))
        expected = self._make_schema(StructField("name", StringType()))
        ok, report = compare_schemas_primitive_ignore_order(actual, expected, case_insensitive=True)
        assert ok is True
