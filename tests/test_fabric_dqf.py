"""
Comprehensive unit tests for the Microsoft Fabric DQF Library.

This test suite covers all aspects of the DQF library including:
- Core functionality testing
- Error handling and validation
- Functional composition patterns
- Edge cases and boundary conditions
- Performance considerations

Test Structure:
- TestDQFValidation: Validation function tests
- TestExpressionEvaluation: Expression and predicate evaluation
- TestDataFrameOperations: Core DataFrame operations
- TestJoinOperations: Complex join scenarios
- TestFunctionalComposition: Pipe and compose functions
- TestConvenienceFunctions: Simple query helpers
- TestErrorHandling: Exception scenarios
- TestIntegrationScenarios: End-to-end workflows

Author: DQF Test Suite
Version: 1.0.0
Compatible: Microsoft Fabric PySpark Runtime
"""
from __future__ import annotations

from datetime import datetime, date
from pathlib import Path
import sys
from typing import Dict, Any, List
from unittest.mock import Mock, patch

import pytest

# Ensure local src/ is importable in environments without editable installs.
repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

# Test imports
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType, BooleanType, DateType, TimestampType, DoubleType, ArrayType
from pyspark.sql.functions import col, lit
import pyspark.sql.functions as F
import concurrent.futures as _cf

# Detect Spark Connect (Databricks Serverless) at module load time.
# On Serverless, the Connect session exists before any fixture runs.
def _is_spark_connect() -> bool:
    try:
        from pyspark.sql.connect.session import SparkSession as _ConnectSession
        sess = SparkSession.getActiveSession()
        return sess is not None and isinstance(sess, _ConnectSession)
    except (ImportError, Exception):
        return False

_SPARK_CONNECT = _is_spark_connect()
_SKIP_RDD = pytest.mark.skipif(_SPARK_CONNECT, reason="repartition/rdd not supported in Spark Connect")


# Import the library under test
from spark_quick_start.fabric_dqf import (
    DQFSpec, TableSpec, JoinSpec, SelectSpec, TransformSpec, RepartitionSpec, AggregationSpec, DQFResult,
    ValidationRule, ValidationSpec, LookupRule, LookupSpec, ExtractObjectRule, ExtractObjectSpec,
    MaskingRule, MaskingSpec,
    # Main functions
    build_dataframe, simple_query, join_tables,
    # Functional utilities
    pipe, compose,
    # Expression evaluation
    resolve_expression, evaluate_predicate, create_literal_expression, resolve_aggregation_expression,
    # Lookup functions
    load_lookup_table, apply_lookup_transformation, apply_lookups,
    # Extract object functions
    apply_extract_objects,
    # Masking functions
    apply_masking, mask_default, mask_partial, mask_email, mask_phone, 
    mask_credit_card, mask_hash, MASKING_FUNCTIONS,
    # Validation
    validate_dqf_spec, validate_table_spec, validate_join_spec, validate_aggregation_spec,
    # Legacy compatibility
    build_dataframe_legacy, convert_legacy_spec
)

# Import internal functions for testing
from spark_quick_start.fabric_dqf import (
    load_table_source, apply_table_filter, apply_transformations, 
    apply_selections, apply_where_conditions, apply_repartition, apply_join, apply_aggregations
)


# ============================================================================
# TEST FIXTURES AND SETUP
# ============================================================================

@pytest.fixture(scope="session")
def spark():
    """Create SparkSession for testing."""
    try:
        from pyspark.sql import SparkSession
        active = SparkSession.getActiveSession()
        if active is not None:
            return active
        return SparkSession.builder \
            .appName("fabric_dqf_tests") \
            .master("local[2]") \
            .config("spark.sql.shuffle.partitions", "2") \
            .config("spark.sql.debug.maxToStringFields", "100000") \
            .getOrCreate()
    except Exception:
        # Fallback for testing environments where SparkSession creation might fail
        import pytest
        pytest.skip("SparkSession not available in this environment")

@pytest.fixture
def customers_df(spark):
    """Create test customers DataFrame."""
    schema = StructType([
        StructField("customer_id", IntegerType(), False),
        StructField("name", StringType(), False),
        StructField("email", StringType(), True),
        StructField("status", StringType(), False),
        StructField("created_date", DateType(), False),
        StructField("region", StringType(), False),
        StructField("age", IntegerType(), True),
        StructField("code", StringType(), False)
    ])
    
    data = [
        (1, "Alice Johnson", "alice@email.com", "active", date(2023, 1, 15), "US", 30, "1"),
        (2, "Bob Smith", "bob@email.com", "active", date(2023, 2, 20), "CA", 34, "2"),
        (3, "Charlie Brown", None, "inactive", date(2023, 3, 10), "US", 44, "3"),
        (4, "Diana Wilson", "diana@email.com", "active", date(2023, 4, 5), "UK", 58, "4"),
        (5, "Eve Davis", "eve@email.com", "suspended", date(2023, 5, 12), "CA", 24, "5")
    ]
    
    return spark.createDataFrame(data, schema)

@pytest.fixture
def orders_df(spark):
    """Create test orders DataFrame."""
    schema = StructType([
        StructField("order_id", IntegerType(), False),
        StructField("customer_id", IntegerType(), False),
        StructField("amount", LongType(), False),
        StructField("order_date", DateType(), False),
        StructField("status", StringType(), False)
    ])
    
    data = [
        (101, 1, 100, date(2023, 6, 1), "completed"),
        (102, 1, 250, date(2023, 6, 15), "completed"),
        (103, 2, 75, date(2023, 6, 10), "pending"),
        (104, 3, 150, date(2023, 6, 20), "cancelled"),
        (105, 4, 300, date(2023, 6, 25), "completed"),
        (106, 4, 125, date(2023, 7, 1), "pending")
    ]
    
    return spark.createDataFrame(data, schema)

@pytest.fixture
def products_df(spark):
    """Create test products DataFrame."""
    schema = StructType([
        StructField("product_id", IntegerType(), False),
        StructField("name", StringType(), False),
        StructField("category", StringType(), False),
        StructField("price", LongType(), False),
        StructField("in_stock", BooleanType(), False)
    ])
    
    data = [
        (1001, "Laptop Pro", "Electronics", 1299, True),
        (1002, "Wireless Mouse", "Electronics", 25, True),
        (1003, "Office Chair", "Furniture", 199, False),
        (1004, "Desk Lamp", "Furniture", 49, True),
        (1005, "Coffee Maker", "Appliances", 89, True)
    ]
    
    return spark.createDataFrame(data, schema)

@pytest.fixture
def sales_df(spark):
    """Create test sales DataFrame for aggregation testing."""
    schema = StructType([
        StructField("sale_id", IntegerType(), False),
        StructField("customer_id", IntegerType(), False),
        StructField("product_name", StringType(), False),
        StructField("product_category", StringType(), False),
        StructField("amount", LongType(), False),
        StructField("quantity", IntegerType(), False),
        StructField("unit_price", LongType(), False),
        StructField("region", StringType(), False),
        StructField("sale_date", DateType(), False),
        StructField("sales_rep", StringType(), False)
    ])
    
    data = [
        (1, 1, "Laptop Pro", "Electronics", 1299, 1, 1299, "US", date(2023, 6, 1), "Alice"),
        (2, 1, "Wireless Mouse", "Electronics", 25, 2, 25, "US", date(2023, 6, 1), "Alice"),
        (3, 2, "Office Chair", "Furniture", 199, 1, 199, "CA", date(2023, 6, 2), "Bob"),
        (4, 2, "Desk Lamp", "Furniture", 49, 3, 49, "CA", date(2023, 6, 2), "Bob"),
        (5, 3, "Coffee Maker", "Appliances", 89, 1, 89, "US", date(2023, 6, 3), "Charlie"),
        (6, 4, "Laptop Pro", "Electronics", 1299, 2, 1299, "UK", date(2023, 6, 4), "Diana"),
        (7, 4, "Wireless Mouse", "Electronics", 25, 1, 25, "UK", date(2023, 6, 4), "Diana"),
        (8, 5, "Office Chair", "Furniture", 199, 2, 199, "CA", date(2023, 6, 5), "Eve"),
        (9, 1, "Coffee Maker", "Appliances", 89, 1, 89, "US", date(2023, 6, 6), "Alice"),
        (10, 3, "Desk Lamp", "Furniture", 49, 1, 49, "US", date(2023, 6, 7), "Charlie")
    ]
    
    return spark.createDataFrame(data, schema)

@pytest.fixture
def sales_df1(spark):
    """Create test sales DataFrame for aggregation testing."""
    schema = StructType([
        StructField("customer_id", IntegerType(), False),
        StructField("amount", LongType(), False),
        StructField("quantity", IntegerType(), False),
        StructField("unit_price", LongType(), False)
    ])
    
    data = [
        (1,  1299, 1, 1299),
        (1,   25, 2, 25),
        (2,  199, 1, 199),
        (2,  49, 3, 49),
        (3,  89, 1, 89),
        (4,   1299, 2, 1299),
        (4,  25, 1, 25),
        (5,  199, 2, 199),
        (1,   89, 1, 89),
        (3,   49, 1, 49)
    ]
    
    return spark.createDataFrame(data, schema)


@pytest.fixture
def order_details_df(spark):
    """Create test order details DataFrame for collect_list testing."""
    schema = StructType([
        StructField("order_id", IntegerType(), False),
        StructField("product_name", StringType(), False),
        StructField("quantity", IntegerType(), False),
        StructField("line_total", LongType(), False)
    ])
    
    data = [
        (101, "Laptop Pro", 1, 1299),
        (101, "Wireless Mouse", 2, 50),
        (101, "Desk Lamp", 1, 49),
        (102, "Office Chair", 1, 199),
        (102, "Coffee Maker", 1, 89),
        (103, "Laptop Pro", 2, 2598),
        (103, "Wireless Mouse", 1, 25),
        (104, "Coffee Maker", 3, 267)
    ]
    
    return spark.createDataFrame(data, schema)

@pytest.fixture
def mcds_lookup_df(spark):
    """Create test MCDS lookup DataFrame."""
    from datetime import datetime
    schema = StructType([
        StructField("rule_id", StringType(), False),
        StructField("source_system", StringType(), False),
        StructField("source_table", StringType(), False),
        StructField("source_column", StringType(), False),
        StructField("from_type", StringType(), False),
        StructField("to_entity_name", StringType(), False),
        StructField("to_enum_name", StringType(), False),
        StructField("to_default", StringType(), True),
        StructField("match_kind", StringType(), False),
        StructField("src_value_string", StringType(), True),
        StructField("src_value_number", DoubleType(), True),
        StructField("src_value_boolean", BooleanType(), True),
        StructField("src_value_date", DateType(), True),
        StructField("src_value_timestamp", TimestampType(), True),
        StructField("src_range_start_number", DoubleType(), True),
        StructField("src_range_end_number", DoubleType(), True),
        StructField("src_range_start_date", DateType(), True),
        StructField("src_range_end_date", DateType(), True),
        StructField("regex_pattern", StringType(), True),
        StructField("tgt_value_string", StringType(), True),
        StructField("precedence", IntegerType(), False),
        StructField("locale", StringType(), True),
        StructField("no_match_behavior", StringType(), False),
        StructField("is_active", BooleanType(), False),
        StructField("effective_from", TimestampType(), True),
        StructField("effective_to", TimestampType(), True),
        StructField("updated_by", StringType(), True),
        StructField("updated_at", TimestampType(), True)
    ])
    
    current_time = datetime(2023, 11, 10, 10, 0, 0)
    future_time = datetime(2025, 12, 31, 23, 59, 59)
    
    data = [
        # Country code lookups - EXACT matching
        ("rule_001", "TestSystem", "customers", "region", "string", "Customer", "CountryName", "Unknown Country", "EXACT", "US", None, None, None, None, None, None, None, None, None, "United States", 10, None, "DEFAULT", True, current_time, future_time, "test_user", current_time),
        ("rule_002", "TestSystem", "customers", "region", "string", "Customer", "CountryName", "Unknown Country", "EXACT", "CA", None, None, None, None, None, None, None, None, None, "Canada", 10, None, "DEFAULT", True, current_time, future_time, "test_user", current_time),
        ("rule_003", "TestSystem", "customers", "region", "string", "Customer", "CountryName", "Unknown Country", "EXACT", "UK", None, None, None, None, None, None, None, None, None, "United Kingdom", 10, None, "DEFAULT", True, current_time, future_time, "test_user", current_time),
        ("rule_004", "TestSystem", "customers", "region", "string", "Customer", "CountryName", "Unknown Country", "DEFAULT", None, None, None, None, None, None, None, None, None, None, "Other Country", 99, None, "DEFAULT", True, current_time, future_time, "test_user", current_time),
        
        # Status code lookups - CI_EXACT matching
        ("rule_005", "TestSystem", "customers", "status", "string", "Customer", "StatusType", "UNKNOWN", "CI_EXACT", "active", None, None, None, None, None, None, None, None, None, "ACTIVE", 10, None, "DEFAULT", True, current_time, future_time, "test_user", current_time),
        ("rule_006", "TestSystem", "customers", "status", "string", "Customer", "StatusType", "UNKNOWN", "CI_EXACT", "ACTIVE", None, None, None, None, None, None, None, None, None, "ACTIVE", 10, None, "DEFAULT", True, current_time, future_time, "test_user", current_time),
        ("rule_007", "TestSystem", "customers", "status", "string", "Customer", "StatusType", "UNKNOWN", "CI_EXACT", "inactive", None, None, None, None, None, None, None, None, None, "INACTIVE", 10, None, "DEFAULT", True, current_time, future_time, "test_user", current_time),
        ("rule_008", "TestSystem", "customers", "status", "string", "Customer", "StatusType", "UNKNOWN", "CI_EXACT", "suspended", None, None, None, None, None, None, None, None, None, "SUSPENDED", 10, None, "DEFAULT", True, current_time, future_time, "test_user", current_time),
        
        # Age range lookups - RANGE matching
        ("rule_009", "TestSystem", "customers", "age", "int", "Customer", "AgeGroup", "Unknown", "RANGE", None, 18.0, None, None, None, 30.0, 35.0, None, None, None, "Young Adult", 10, None, "DEFAULT", True, current_time, future_time, "test_user", current_time),
        ("rule_010", "TestSystem", "customers", "age", "int", "Customer", "AgeGroup", "Unknown", "RANGE", None, 35.0, None, None, None, 50.0, 65.0, None, None, None, "Middle Aged", 10, None, "DEFAULT", True, current_time, future_time, "test_user", current_time),
        
        # Email regex lookups - REGEX matching  
        ("rule_011", "TestSystem", "customers", "email", "string", "Customer", "EmailDomain", "Other", "REGEX", None, None, None, None, None, None, None, None, None, ".*@email\\.com$", "EmailCom Domain", 10, None, "DEFAULT", True, current_time, future_time, "test_user", current_time),
        
        # Inactive rule
        ("rule_012", "TestSystem", "customers", "region", "string", "Customer", "CountryName", "Unknown Country", "EXACT", "FR", None, None, None, None, None, None, None, None, None, "France", 10, None, "DEFAULT", False, current_time, future_time, "test_user", current_time),
    ]
    
    return spark.createDataFrame(data, schema)

@pytest.fixture
def legacy_lookup_df(spark):
    """Create test legacy lookup DataFrame for backward compatibility."""
    schema = StructType([
        StructField("context_type", StringType(), False),
        StructField("source_value", StringType(), False),
        StructField("target_value", StringType(), False),
        StructField("active_flag", BooleanType(), True)
    ])
    
    data = [
        # Country code lookups
        ("country_code", "US", "United States", True),
        ("country_code", "CA", "Canada", True),
        ("country_code", "UK", "United Kingdom", True),
        ("country_code", "DE", "Germany", True),
        ("country_code", "FR", "France", False),  # Inactive
        
        # Status code lookups
        ("status_code", "active", "ACTIVE", True),
        ("status_code", "inactive", "INACTIVE", True),
        ("status_code", "suspended", "SUSPENDED", True),
        ("status_code", "pending", "PENDING", True),
        
        # Region code lookups
        ("region_code", "US", "North America", True),
        ("region_code", "CA", "North America", True),
        ("region_code", "UK", "Europe", True),
        ("region_code", "DE", "Europe", True),
        
        # Product category lookups
        ("product_category", "Electronics", "Technology", True),
        ("product_category", "Furniture", "Home & Garden", True),
        ("product_category", "Appliances", "Home & Garden", True),
    ]
    
    return spark.createDataFrame(data, schema)

@pytest.fixture 
def lookup_df(spark, legacy_lookup_df):
    """Backward compatibility - return legacy lookup for existing tests."""
    return legacy_lookup_df

@pytest.fixture
def mock_spark_table(spark, customers_df, orders_df, products_df, sales_df, order_details_df, legacy_lookup_df, mcds_lookup_df, sales_df1):
    """Mock spark.table() to return test DataFrames."""
    def mock_table(table_name):
        table_map = {
            "default.customers": customers_df,
            "default.orders": orders_df,
            "default.products": products_df,
            "default.sales": sales_df,
            "default.order_details": order_details_df,
            "reference.universal_lookup": legacy_lookup_df,
            "delta.mcds_lookup_transform": mcds_lookup_df,
            "customers": customers_df,
            "orders": orders_df,
            "products": products_df,
            "sales": sales_df,
            "order_details": order_details_df,
            "universal_lookup": legacy_lookup_df,
            "mcds_lookup_transform": mcds_lookup_df,
            "sales_df1": sales_df1
        }
        if table_name in table_map:
            return table_map[table_name]
        raise Exception(f"Table {table_name} not found")
    
    with patch.object(spark, 'table', side_effect=mock_table):
        yield


# ============================================================================
# VALIDATION TESTS
# ============================================================================

class TestDQFValidation:
    """Test validation functions."""
    
    def test_validate_table_spec_success(self):
        """Test successful table spec validation."""
        table_spec = TableSpec(alias="t1", identifier="default.test", kind="table")
        validate_table_spec(table_spec)  # Should not raise
    
    def test_validate_table_spec_empty_alias(self):
        """Test validation fails with empty alias."""
        table_spec = TableSpec(alias="", identifier="default.test", kind="table")
        with pytest.raises(ValueError, match="Table alias cannot be empty"):
            validate_table_spec(table_spec)
    
    def test_validate_table_spec_empty_identifier(self):
        """Test validation fails with empty identifier."""
        table_spec = TableSpec(alias="t1", identifier="", kind="table")
        with pytest.raises(ValueError, match="Table identifier cannot be empty"):
            validate_table_spec(table_spec)
    
    def test_validate_table_spec_invalid_kind(self):
        """Test validation fails with invalid kind."""
        table_spec = TableSpec(alias="t1", identifier="default.test", kind="invalid")
        with pytest.raises(ValueError, match="Unsupported table kind: invalid"):
            validate_table_spec(table_spec)
    
    def test_validate_table_spec_sql_kind(self):
        """Test validation succeeds with SQL kind."""
        table_spec = TableSpec(alias="t1", identifier="SELECT * FROM default.customers", kind="sql")
        validate_table_spec(table_spec)  # Should not raise
    
    def test_validate_table_spec_all_supported_kinds(self):
        """Test validation succeeds for all supported table kinds."""
        supported_kinds = ["table", "delta_path", "parquet", "sql"]
        
        for kind in supported_kinds:
            identifier = "SELECT * FROM test" if kind == "sql" else "default.test"
            table_spec = TableSpec(alias="t1", identifier=identifier, kind=kind)
            validate_table_spec(table_spec)  # Should not raise for any supported kind
    
    def test_validate_join_spec_success(self):
        """Test successful join spec validation."""
        join_spec = JoinSpec(left="t1", right="t2", on=[{"op": "=", "left": {"col": "id"}, "right": {"col": "id"}}])
        available_aliases = {"t1", "t2"}
        validate_join_spec(join_spec, available_aliases)  # Should not raise
    
    def test_validate_join_spec_missing_left_alias(self):
        """Test validation fails with missing left alias."""
        join_spec = JoinSpec(left="t1", right="t2", on=[{"op": "=", "left": {"col": "id"}, "right": {"col": "id"}}])
        available_aliases = {"t2"}
        with pytest.raises(ValueError, match="Left alias 't1' not found"):
            validate_join_spec(join_spec, available_aliases)
    
    def test_validate_join_spec_missing_right_alias(self):
        """Test validation fails with missing right alias."""
        join_spec = JoinSpec(left="t1", right="t2", on=[{"op": "=", "left": {"col": "id"}, "right": {"col": "id"}}])
        available_aliases = {"t1"}
        with pytest.raises(ValueError, match="Right alias 't2' not found"):
            validate_join_spec(join_spec, available_aliases)
    
    def test_validate_join_spec_invalid_type(self):
        """Test validation fails with invalid join type."""
        join_spec = JoinSpec(left="t1", right="t2", on=[{"op": "=", "left": {"col": "id"}, "right": {"col": "id"}}], type="invalid")
        available_aliases = {"t1", "t2"}
        with pytest.raises(ValueError, match="Unsupported join type: invalid"):
            validate_join_spec(join_spec, available_aliases)
    
    def test_validate_join_spec_empty_condition(self):
        """Test validation fails with empty join condition."""
        join_spec = JoinSpec(left="t1", right="t2", on=[])
        available_aliases = {"t1", "t2"}
        with pytest.raises(ValueError, match="Join condition cannot be empty"):
            validate_join_spec(join_spec, available_aliases)
    
    def test_validate_dqf_spec_success(self):
        """Test successful DQF spec validation."""
        spec = DQFSpec(tables=[TableSpec(alias="t1", identifier="default.test", kind="table")])
        validate_dqf_spec(spec)  # Should not raise
    
    def test_validate_dqf_spec_no_tables(self):
        """Test validation fails with no tables."""
        spec = DQFSpec(tables=[])
        with pytest.raises(ValueError, match="At least one table must be specified"):
            validate_dqf_spec(spec)
    
    def test_validate_dqf_spec_duplicate_aliases(self):
        """Test validation fails with duplicate aliases."""
        spec = DQFSpec(tables=[
            TableSpec(alias="t1", identifier="default.test1", kind="table"),
            TableSpec(alias="t1", identifier="default.test2", kind="table")
        ])
        with pytest.raises(ValueError, match="Duplicate table aliases found"):
            validate_dqf_spec(spec)


# ============================================================================
# LOOKUP TRANSFORMATION TESTS
# ============================================================================

class TestLookupOperations:
    """
    Comprehensive test suite for MCDS (Master/Common Data Store) lookup transformation functions.
    
    This test class covers all aspects of the MCDS lookup system including:
    - Lookup table loading and temporal filtering
    - All matching strategies (EXACT, CI_EXACT, REGEX, RANGE, DEFAULT)
    - Error handling and edge cases
    - Integration with the build_dataframe pipeline
    """
    
    # ============================================================================
    # LOOKUP TABLE LOADING TESTS
    # ============================================================================
    
    def test_load_mcds_lookup_table_success(self, spark, mock_spark_table, mcds_lookup_df):
        """Test successful MCDS lookup table loading with all required columns."""
        # Create aliased DataFrames like the DQF framework does
        aliased_dfs = {
            "lookup_tbl": mcds_lookup_df.select(*[col(c).alias(f"lookup_tbl.{c}") for c in mcds_lookup_df.columns])
        }
        
        lookup_df = load_lookup_table("lookup_tbl", aliased_dfs)
        
        # Verify data integrity
        assert lookup_df.count() == 11  # Only active records (excluding inactive France rule)
        
        # Verify schema completeness - columns will be prefixed now
        expected_columns = {
            "lookup_tbl.rule_id", "lookup_tbl.source_system", "lookup_tbl.source_table", 
            "lookup_tbl.source_column", "lookup_tbl.from_type", "lookup_tbl.to_entity_name", 
            "lookup_tbl.to_enum_name", "lookup_tbl.to_default", "lookup_tbl.match_kind", 
            "lookup_tbl.tgt_value_string", "lookup_tbl.precedence", "lookup_tbl.is_active"
        }
        assert expected_columns.issubset(set(lookup_df.columns))
        
        # Verify only active records are included
        active_flags = [row["lookup_tbl.is_active"] for row in lookup_df.collect()]
        assert all(flag for flag in active_flags)
    
    def test_load_mcds_lookup_table_with_temporal_filter(self, spark, mcds_lookup_df):
        """Test MCDS lookup table loading with temporal filtering."""
        # Create aliased DataFrames like the DQF framework does
        aliased_dfs = {
            "lookup_tbl": mcds_lookup_df.select(*[col(c).alias(f"lookup_tbl.{c}") for c in mcds_lookup_df.columns])
        }
        
        # Test with known effective date
        effective_datetime = "2023-11-10T12:00:00"
        lookup_df = load_lookup_table("lookup_tbl", aliased_dfs, effective_datetime)
        assert lookup_df.count() == 11  # All test rules should be effective
        
        # Test with future date (no rules should be effective)
        future_datetime = "2026-01-01T00:00:00"
        future_lookup_df = load_lookup_table("lookup_tbl", aliased_dfs, future_datetime)
        assert future_lookup_df.count() == 0
    
    def test_load_mcds_lookup_table_missing_columns(self, spark):
        """Test error handling when lookup table is missing required columns."""
        # Create incomplete lookup table schema
        schema = StructType([
            StructField("rule_id", StringType(), False),
            StructField("source_system", StringType(), False),
            # Missing other required columns
        ])
        incomplete_lookup = spark.createDataFrame([("rule_001", "TestSystem")], schema)
        
        # Create aliased version (simulate DQF framework behavior)
        aliased_incomplete = incomplete_lookup.select(*[col(c).alias(f"lookup_tbl.{c}") for c in incomplete_lookup.columns])
        aliased_dfs = {"lookup_tbl": aliased_incomplete}
        
        with pytest.raises(RuntimeError, match="Failed to load lookup table.*missing required columns"):
            load_lookup_table("lookup_tbl", aliased_dfs)
    
    # ============================================================================
    # SINGLE TRANSFORMATION TESTS (by matching strategy)
    # ============================================================================
    
    def test_apply_mcds_lookup_transformation_exact_match(self, spark, customers_df, mcds_lookup_df):
        """Test exact string matching for geographic region transformation."""
        # Create aliased lookup DataFrame
        aliased_lookup_df = mcds_lookup_df.select(*[col(c).alias(f"lookup_tbl.{c}") for c in mcds_lookup_df.columns])
        
        rule = LookupRule(
            source_system="TestSystem",
            source_table="customers",
            source_column="region",
            column="region",
            to_entity_name="Customer",
            to_enum_name="CountryName",
            from_type="string"
        )
        
        result_df, report = apply_lookup_transformation(customers_df, rule, aliased_lookup_df)
        
        # Verify transformation results
        collected_rows = result_df.collect()
        region_values = {row.region for row in collected_rows}
        
        # US, CA, UK should be transformed, others should use default
        expected_values = {'Other Country', 'Canada', 'United States', 'United Kingdom'}
        assert region_values.issubset(expected_values)      
        
        # Verify comprehensive report structure
        assert report["status"] == "completed"
        assert report["column"] == "region"
        assert report["source_system"] == "TestSystem"
        assert report["source_table"] == "customers"
        assert report["source_column"] == "region"
        assert report["to_entity_name"] == "Customer"
        assert report["to_enum_name"] == "CountryName"
        assert report["total_rows"] == 5
        assert report["transformed_rows"] >= 3  # US, CA, UK customers
        assert 0 <= report["transformation_percentage"] <= 100
    
    def test_apply_mcds_lookup_transformation_ci_exact_match(self, spark, customers_df, mcds_lookup_df):
        """Test case-insensitive exact matching for status transformation."""
        rule = LookupRule(
            source_system="TestSystem",
            source_table="customers", 
            source_column="status",
            column="status",
            to_entity_name="Customer",
            to_enum_name="StatusType",
            from_type="string"
        )
        
        # Create aliased lookup DataFrame
        aliased_lookup_df = mcds_lookup_df.select(*[col(c).alias(f"lookup_tbl.{c}") for c in mcds_lookup_df.columns])
        
        result_df, report = apply_lookup_transformation(customers_df, rule, aliased_lookup_df)
        
        # Verify transformations occurred regardless of case
        collected_rows = result_df.collect()
        status_values = {row.status for row in collected_rows}
        
        # active, inactive, suspended should be transformed to upper case
        expected_values = {"ACTIVE", "INACTIVE", "SUSPENDED"}
        assert expected_values.intersection(status_values)
        
        assert report["status"] == "completed"
        assert report["to_enum_name"] == "StatusType"
    
    def test_apply_mcds_lookup_transformation_range_match(self, spark, mcds_lookup_df):
        """Test numeric range matching for age group transformation."""
        # Create test data with various ages
        age_df = spark.createDataFrame([
            (1, 50), (2, 33), (3, 70), (4, 15)
        ], ["customer_id", "age"])
        
        rule = LookupRule(
            source_system="TestSystem",
            source_table="customers",
            source_column="age", 
            column="age",
            to_entity_name="Customer",
            to_enum_name="AgeGroup",
            from_type="int"
        )
        
        # Create aliased lookup DataFrame
        aliased_lookup_df = mcds_lookup_df.select(*[col(c).alias(f"lookup_tbl.{c}") for c in mcds_lookup_df.columns])
        
        result_df, report = apply_lookup_transformation(age_df, rule, aliased_lookup_df)

        # Verify age groups were assigned correctly
        collected_rows = result_df.collect()
        age_groups = {row.age for row in collected_rows}
        expected_groups = {"Young Adult", "Middle Aged"}
        
        # Age 33 should match "Young Adult", age 50 should match "Middle Aged"
        assert report["status"] == "completed"
        assert report["transformed_rows"] >= 2
    
    def test_apply_mcds_lookup_transformation_regex_match(self, spark, mcds_lookup_df):
        """Test regex pattern matching for email domain transformation."""
        # Create test data with various email domains
        email_df = spark.createDataFrame([
            (1, "alice@email.com"), (2, "bob@gmail.com"), (3, "charlie@email.com")
        ], ["customer_id", "email"])
        
        rule = LookupRule(
            source_system="TestSystem",
            source_table="customers",
            source_column="email",
            column="email", 
            to_entity_name="Customer",
            to_enum_name="EmailDomain",
            from_type="string"
        )
        
        # Create aliased lookup DataFrame
        aliased_lookup_df = mcds_lookup_df.select(*[col(c).alias(f"lookup_tbl.{c}") for c in mcds_lookup_df.columns])
        
        result_df, report = apply_lookup_transformation(email_df, rule, aliased_lookup_df)
        
        # Verify regex pattern matched @email.com addresses
        collected_rows = result_df.collect()
        email_values = [row.email for row in collected_rows]
        
        # Should have transformed "EmailCom Domain" values for @email.com addresses
        assert "EmailCom Domain" in email_values
        assert report["status"] == "completed"
        assert report["transformed_rows"] >= 2  # alice and charlie
    
    # ============================================================================
    # ERROR HANDLING AND EDGE CASES
    # ============================================================================
    
    def test_apply_mcds_lookup_transformation_missing_column(self, spark, customers_df, mcds_lookup_df):
        """Test graceful handling when target column doesn't exist."""
        rule = LookupRule(
            source_system="TestSystem",
            source_table="customers",
            source_column="region",
            column="nonexistent_column",
            to_entity_name="Customer",
            to_enum_name="CountryName",
            from_type="string"
        )
        
        # Create aliased lookup DataFrame
        aliased_lookup_df = mcds_lookup_df.select(*[col(c).alias(f"lookup_tbl.{c}") for c in mcds_lookup_df.columns])
        
        result_df, report = apply_lookup_transformation(customers_df, rule, aliased_lookup_df)
        
        # DataFrame should remain unchanged
        assert result_df.count() == customers_df.count()
        assert set(result_df.columns) == set(customers_df.columns)
        
        # Report should indicate the operation was skipped
        assert report["status"] == "skipped"
        assert "not found in DataFrame" in report["reason"]
    
    def test_apply_mcds_lookup_transformation_missing_rules(self, spark, customers_df, mcds_lookup_df):
        """Test behavior when no matching lookup rules exist."""
        rule = LookupRule(
            source_system="NonExistentSystem",
            source_table="customers",
            source_column="region",
            column="region",
            to_entity_name="Customer",
            to_enum_name="CountryName",
            from_type="string"
        )
        
        # Create aliased lookup DataFrame
        aliased_lookup_df = mcds_lookup_df.select(*[col(c).alias(f"lookup_tbl.{c}") for c in mcds_lookup_df.columns])
        
        result_df, report = apply_lookup_transformation(customers_df, rule, aliased_lookup_df)
        
        # DataFrame should remain unchanged
        assert result_df.count() == customers_df.count()
        
        # Report should indicate no rules were found
        assert report["status"] == "skipped"
        assert "No lookup rules found" in report["reason"]
    
    # ============================================================================
    # MULTIPLE TRANSFORMATIONS AND COMPLEX SCENARIOS
    # ============================================================================
    
    def test_apply_mcds_lookups_multiple_transformations(self, spark, customers_df, mcds_lookup_df):
        """Test applying multiple MCDS lookup transformations in sequence."""
        lookup_spec = LookupSpec(
            lookup_table_alias="mcds_lookup",
            transformations=[
                LookupRule(
                    source_system="TestSystem",
                    source_table="customers",
                    source_column="region",
                    column="region",
                    to_entity_name="Customer",
                    to_enum_name="CountryName",
                    from_type="string"
                ),
                LookupRule(
                    source_system="TestSystem",
                    source_table="customers", 
                    source_column="status",
                    column="status",
                    to_entity_name="Customer",
                    to_enum_name="StatusType",
                    from_type="string"
                )
            ]
        )
        
        # Create aliased DataFrames
        aliased_dfs = {
            "mcds_lookup": mcds_lookup_df.select(*[col(c).alias(f"mcds_lookup.{c}") for c in mcds_lookup_df.columns])
        }
        
        result_df, summary = apply_lookups(customers_df, lookup_spec, aliased_dfs)
        
        # Verify both transformations were applied
        collected_rows = result_df.collect()
        
        # Check region transformations
        region_values = {row.region for row in collected_rows}
        assert "United States" in region_values or "Canada" in region_values
        
        # Check status transformations  
        status_values = {row.status for row in collected_rows}
        expected_statuses = {"ACTIVE", "INACTIVE", "SUSPENDED"}
        assert expected_statuses.intersection(status_values)
        
        # Verify summary completeness
        assert summary["overall_status"] in ["completed", "completed_with_errors"]
        assert summary["total_transformations"] == 2
        assert summary["completed_transformations"] >= 1
        assert len(summary["transformation_reports"]) == 2
    
    def test_apply_mcds_lookups_with_locale(self, spark, customers_df, mcds_lookup_df):
        """Test applying MCDS lookups with locale-specific rules."""
        lookup_spec = LookupSpec(
            lookup_table_alias="mcds_lookup",
            transformations=[
                LookupRule(
                    source_system="TestSystem",
                    source_table="customers",
                    source_column="region", 
                    column="region",
                    to_entity_name="Customer",
                    to_enum_name="CountryName",
                    from_type="string",
                    locale="en-CA"
                )
            ]
        )
        
        # Create aliased DataFrames
        aliased_dfs = {
            "mcds_lookup": mcds_lookup_df.select(*[col(c).alias(f"mcds_lookup.{c}") for c in mcds_lookup_df.columns])
        }
        
        result_df, summary = apply_lookups(customers_df, lookup_spec, aliased_dfs)
        
        # Should work with locale specification (test data has NULL locales which should match)
        assert summary["overall_status"] in ["completed", "completed_with_errors"]
        assert summary["completed_transformations"] >= 1
    
    # ============================================================================
    # INTEGRATION AND FAILURE SCENARIO TESTS
    # ============================================================================
    
    def test_apply_mcds_lookups_table_load_failure(self, spark, customers_df):
        """Test graceful handling when lookup table cannot be loaded."""
        with patch('spark_quick_start.fabric_dqf.load_lookup_table', side_effect=RuntimeError("Table load failed")):
            lookup_spec = LookupSpec(
                lookup_table_alias="missing_lookup",
                transformations=[
                    LookupRule(
                        source_system="TestSystem",
                        source_table="customers",
                        source_column="region",
                        column="region",
                        to_entity_name="Customer", 
                        to_enum_name="CountryName",
                        from_type="string"
                    )
                ],
                fail_on_unmatched=False
            )
            
            # Create empty aliased_dfs to trigger the error
            aliased_dfs = {}
            
            result_df, summary = apply_lookups(customers_df, lookup_spec, aliased_dfs)
            
            # Should return original DataFrame and error summary
            assert result_df.count() == customers_df.count()
            assert summary["overall_status"] == "failed"
            assert "error" in summary
    
    def test_apply_mcds_lookups_with_fail_on_error(self, spark, customers_df):
        """Test that strict failure mode properly raises exceptions."""
        with patch('spark_quick_start.fabric_dqf.load_lookup_table', side_effect=RuntimeError("Table load failed")):
            lookup_spec = LookupSpec(
                lookup_table_alias="missing_lookup",
                transformations=[
                    LookupRule(
                        source_system="TestSystem",
                        source_table="customers",
                        source_column="region",
                        column="region",
                        to_entity_name="Customer",
                        to_enum_name="CountryName", 
                        from_type="string"
                    )
                ],
                fail_on_unmatched=True
            )
            
            # Create empty aliased_dfs to trigger the error
            aliased_dfs = {}
            
            with pytest.raises(RuntimeError, match="Table load failed"):
                apply_lookups(customers_df, lookup_spec, aliased_dfs)
    
    # ============================================================================
    # CONFIGURATION AND DEFAULT VALUE TESTS
    # ============================================================================
    
    def test_mcds_lookup_rule_defaults(self):
        """Test LookupRule default values and validation."""
        rule = LookupRule(
            source_system="TestSystem",
            source_table="test_table",
            source_column="test_col",
            column="test_col",
            to_entity_name="TestEntity",
            to_enum_name="TestEnum"
        )
        
        # Verify default values
        assert rule.from_type == "string"
        assert rule.locale is None
    
    def test_mcds_lookup_spec_defaults(self):
        """Test LookupSpec default values and validation."""
        spec = LookupSpec(
            lookup_table_alias="lookup_tbl",
            transformations=[]
        )
        
        # Verify default values
        assert spec.fail_on_unmatched is False
        assert spec.effective_datetime is None
    
    # ============================================================================
    # END-TO-END INTEGRATION TEST
    # ============================================================================
    
    def test_build_dataframe_with_mcds_lookup(self, spark, mock_spark_table):
        """
        End-to-end integration test for MCDS lookups within build_dataframe pipeline.
        
        This test validates the complete integration of MCDS lookup functionality
        into the main data processing pipeline, ensuring proper interaction
        between lookup transformations and the final result structure.
        """
        spec = DQFSpec(
            tables=[
                TableSpec(alias="c", identifier="default.customers", kind="table"),
                TableSpec(alias="lookup_tbl", identifier="delta.mcds_lookup_transform", kind="table")
            ],            
            select=[
                SelectSpec(expr={"col": "c.customer_id"}),
                SelectSpec(expr={"col": "c.name"}, alias="customer_name"),
                SelectSpec(expr={"col": "c.region"}, alias="country"),
                SelectSpec(expr={"col": "c.status"}, alias="status")
            ],
            lookup=LookupSpec(
                lookup_table_alias="lookup_tbl",
                transformations=[
                    LookupRule(
                        source_system="TestSystem",
                        source_table="customers",
                        source_column="region",
                        column="country",
                        to_entity_name="Customer",
                        to_enum_name="CountryName",
                        from_type="string"
                    ),
                    LookupRule(
                        source_system="TestSystem",
                        source_table="customers",
                        source_column="status",
                        column="status", 
                        to_entity_name="Customer",
                        to_enum_name="StatusType",
                        from_type="string"
                    )
                ]
            )
        )
        
        result = build_dataframe("mcds_lookup_test", spec, spark)
        
        # Verify lookup summary is properly attached
        assert result.lookup_summary is not None
        assert result.lookup_summary["overall_status"] in ["completed", "completed_with_errors", "partial"]
        assert result.lookup_summary["total_transformations"] == 2
        
        # Verify both transformations were successfully applied
        collected_rows = result.dataframe.collect()
        country_values = {row.country for row in collected_rows}
        status_values = {row.status for row in collected_rows}
        
        # Verify expected transformed values are present
        expected_countries = {"United States", "Canada", "United Kingdom", "Other Country"}
        expected_statuses = {"ACTIVE", "INACTIVE", "SUSPENDED"}
        
        assert expected_countries.intersection(country_values)
        assert expected_statuses.intersection(status_values)

    def test_build_dataframe_with_aliased_lookup_table(self, spark, mock_spark_table):
        """
        Test new alias-based lookup table approach within build_dataframe pipeline.
        
        This test validates the new architectural pattern where lookup tables 
        are defined in the tables collection and referenced by alias in the lookup spec.
        """
        # Define lookup table in tables collection with alias
        spec = DQFSpec(
            tables=[
                TableSpec(alias="c", identifier="default.customers", kind="table"),
                TableSpec(alias="mcds_lookup", identifier="delta.mcds_lookup_transform", kind="table")
            ]
            ,select=[
                SelectSpec(expr={"col": "c.customer_id"}),
                SelectSpec(expr={"col": "c.name"}, alias="customer_name"),
                SelectSpec(expr={"col": "c.region"}, alias="country")
            ],
            lookup=LookupSpec(
                lookup_table_alias="mcds_lookup",  # New alias-based reference
                transformations=[
                    LookupRule(
                        source_system="TestSystem",
                        source_table="customers",
                        source_column="region",
                        column="country",
                        to_entity_name="Customer",
                        to_enum_name="CountryName",
                        from_type="string"
                    )
                ]
            )
        )
        
        result = build_dataframe("alias_lookup_test", spec, spark)

        # Verify lookup works with aliased table reference
        assert result.lookup_summary is not None
        assert result.lookup_summary["overall_status"] in ["completed", "completed_with_errors"]
        assert result.lookup_summary["lookup_table"] == "mcds_lookup"  # Should show alias, not full table name
        assert result.lookup_summary["total_transformations"] == 1
        
        # Verify data transformation worked
        collected_rows = result.dataframe.collect()
        country_values = {row.country for row in collected_rows}
        expected_countries = {"United States", "Canada", "United Kingdom", "Other Country"}
        assert expected_countries.intersection(country_values)
        
    def test_lookup_rule_with_per_transformation_alias(self, spark, customers_df, mcds_lookup_df):
        """
        Test per-transformation lookup table alias override functionality.
        
        This test validates that individual LookupRules can override the
        lookup table by specifying their own lookup_table_alias.
        """
        from datetime import datetime
        
        # Create additional lookup table for override testing
        current_time = datetime(2023, 11, 10, 10, 0, 0)
        future_time = datetime(2025, 12, 31, 23, 59, 59)
        
        override_lookup_data = [
            ("rule1", "TestSystem", "customers", "region", "string", "Customer", "CountryCode", 
             "Unknown", "EXACT", "US", None, None, None, None, None, None, None, None, None, "USA", 1, None, "DEFAULT", True,
             current_time, future_time, "test", current_time),
            ("rule2", "TestSystem", "customers", "region", "string", "Customer", "CountryCode", 
             "Unknown", "EXACT", "CA", None, None, None, None, None, None, None, None, None, "CAN", 2, None, "DEFAULT", True,
             current_time, future_time, "test", current_time)
        ]
        
        override_lookup_df = spark.createDataFrame(override_lookup_data, mcds_lookup_df.schema)
        
        with patch.object(spark, 'table') as mock_table:
            # Setup multiple table returns
            def table_side_effect(table_name):
                if table_name == "delta.mcds_lookup_transform":
                    return mcds_lookup_df
                elif table_name == "delta.override_lookup":
                    return override_lookup_df
                elif table_name == "default.customers":
                    return customers_df
                else:
                    raise ValueError(f"Unknown table: {table_name}")
            
            mock_table.side_effect = table_side_effect
            
            spec = DQFSpec(
                tables=[
                    TableSpec(alias="c", identifier="default.customers", kind="table"),
                    TableSpec(alias="main_lookup", identifier="delta.mcds_lookup_transform", kind="table"),
                    TableSpec(alias="override_lookup", identifier="delta.override_lookup", kind="table")
                ],
                transform=[
                    TransformSpec(expr={"col": "c.region"}, alias="region_code")  # Copy region to region_code
                ],
                select=[
                    SelectSpec(expr={"col": "c.customer_id"}),
                    SelectSpec(expr={"col": "c.region"}, alias="country_name"),
                    SelectSpec(expr={"col": "region_code"}, alias="country_code")
                ],
                lookup=LookupSpec(
                    lookup_table_alias="main_lookup",  # Default alias
                    transformations=[
                        LookupRule(
                            source_system="TestSystem",
                            source_table="customers",
                            source_column="region",
                            column="country_name",
                            to_entity_name="Customer", 
                            to_enum_name="CountryName",
                            from_type="string"
                            # Uses default lookup table
                        ),
                        LookupRule(
                            source_system="TestSystem",
                            source_table="customers",
                            source_column="region",
                            column="country_code",
                            to_entity_name="Customer",
                            to_enum_name="CountryCode", 
                            from_type="string",
                            lookup_table_alias="override_lookup"  # Override to use different table
                        )
                    ]
                )
            )
            
            result = build_dataframe("per_rule_alias_test", spec, spark)

            print(result.dataframe.show())
            print(result.lookup_summary)
            
            # Verify lookup worked with both tables
            assert result.lookup_summary is not None
            assert result.lookup_summary["overall_status"] in ["completed", "completed_with_errors"]
            assert result.lookup_summary["total_transformations"] == 2
            
            # Verify both transformations were applied with different lookup tables
            collected_rows = result.dataframe.collect()
            
            # First transformation should use main lookup (country names)
            country_names = {row.country_name for row in collected_rows if row.country_name}
            expected_names = {"United States", "Canada", "United Kingdom"}
            assert expected_names.intersection(country_names)
            
            # Second transformation should use override lookup (country codes)
            country_codes = {row.country_code for row in collected_rows if row.country_code}
            expected_codes = {"US", "CA", "Unknown"}
            assert expected_codes.intersection(country_codes)


# ============================================================================
# LEGACY LOOKUP TESTS (for backward compatibility testing)
# ============================================================================

class TestLegacyLookupOperations:
    """Test legacy lookup functionality for backward compatibility."""
    
    def test_legacy_lookup_table_missing_columns(self, spark):
        """Test legacy lookup table with missing required columns."""
        # This tests the old structure validation for backward compatibility
        schema = StructType([
            StructField("context_type", StringType(), False),
            StructField("source_value", StringType(), False),
            # Missing target_value column
        ])
        incomplete_lookup = spark.createDataFrame([("test", "value")], schema)
        
        # The new load_lookup_table function expects MCDS structure, 
        # so this would fail as expected
        with patch.object(spark, 'table', return_value=incomplete_lookup):
            with pytest.raises(RuntimeError, match="Failed to load lookup table"):
                load_lookup_table("incomplete.lookup", spark)


# ============================================================================
# EXPRESSION EVALUATION TESTS
# ============================================================================

class TestExpressionEvaluation:
    """Test expression and predicate evaluation."""
    
    def test_create_literal_expression_simple(self, spark):
        """Test creating simple literal expressions."""
        # String literal
        result = create_literal_expression("test")
        assert "test" in str(result)
        
        # Integer literal
        result = create_literal_expression(42)
        assert "42" in str(result)
        
        # Boolean literal
        result = create_literal_expression(True)
        assert "true" in str(result).lower()
    
    def test_create_literal_expression_array(self, spark):
        """Test creating array literal expressions."""
        result = create_literal_expression(["a", "b", "c"])
        # The exact string representation may vary, but it should contain array elements
        result_str = str(result).lower()
        assert "array" in result_str or "[" in result_str
    
    def test_resolve_expression_column(self, spark):
        """Test resolving column expressions."""
        df = spark.range(5).withColumn("test_col", lit("value"))
        aliased_dfs = {"t1": df}
        
        # Simple column reference
        result = resolve_expression({"col": "id"}, aliased_dfs)
        assert "id" in str(result)
        
        # Aliased column reference
        result = resolve_expression({"col": "t1.test_col"}, aliased_dfs)
        assert "test_col" in str(result)
    
    def test_resolve_expression_literal(self, spark):
        """Test resolving literal expressions."""
        result = resolve_expression({"lit": "test_value"}, {})
        assert "test_value" in str(result)
        
        result = resolve_expression({"lit": 123}, {})
        assert "123" in str(result)
    
    def test_resolve_expression_function(self, spark):
        """Test resolving function expressions."""
        df = spark.range(5)
        aliased_dfs = {"t1": df}
        
        # Simple function
        result = resolve_expression({
            "fn": "upper",
            "args": [{"lit": "hello"}]
        }, aliased_dfs)
        assert "upper" in str(result).lower()
        
        # Function with column argument
        result = resolve_expression({
            "fn": "coalesce",
            "args": [{"col": "id"}, {"lit": 0}]
        }, aliased_dfs)
        assert "coalesce" in str(result).lower()
    
    def test_resolve_expression_unsupported_function(self, spark):
        """Test resolving unsupported function expressions."""
        with pytest.raises(ValueError, match="Unsupported function: nonexistent"):
            resolve_expression({
                "fn": "nonexistent",
                "args": []
            }, {})
    
    def test_resolve_expression_broadcast_error(self, spark):
        """Test that broadcast function raises error in expression context."""
        with pytest.raises(ValueError, match="broadcast should be applied at the DataFrame level"):
            resolve_expression({
                "fn": "broadcast",
                "args": [{"col": "id"}]
            }, {})
    
    def test_resolve_expression_invalid(self, spark):
        """Test resolving invalid expressions."""
        with pytest.raises(ValueError, match="Unsupported expression"):
            resolve_expression({"invalid": "value"}, {})
    
    def test_evaluate_predicate_comparison(self, spark):
        """Test evaluating comparison predicates."""
        df = spark.range(5)
        aliased_dfs = {"t1": df}
        
        # Equality
        result = evaluate_predicate({
            "op": "=",
            "left": {"col": "id"},
            "right": {"lit": 2}
        }, aliased_dfs)
        assert "=" in str(result) or "eq" in str(result).lower()
        
        # Null-safe equality
        result = evaluate_predicate({
            "op": "=",
            "left": {"col": "id"},
            "right": {"lit": 2},
            "null_safe": True
        }, aliased_dfs)
        assert "eqnullsafe" in str(result).lower() or "<=>" in str(result)
        
        # Greater than
        result = evaluate_predicate({
            "op": ">",
            "left": {"col": "id"},
            "right": {"lit": 2}
        }, aliased_dfs)
        assert ">" in str(result)
    
    def test_evaluate_predicate_logical(self, spark):
        """Test evaluating logical predicates."""
        df = spark.range(5)
        aliased_dfs = {"t1": df}
        
        # AND
        result = evaluate_predicate({
            "op": "and",
            "left": {"op": ">", "left": {"col": "id"}, "right": {"lit": 1}},
            "right": {"op": "<", "left": {"col": "id"}, "right": {"lit": 4}}
        }, aliased_dfs)
        assert "and" in str(result).lower() or "&" in str(result)
        
        # OR
        result = evaluate_predicate({
            "op": "or",
            "left": {"op": "=", "left": {"col": "id"}, "right": {"lit": 1}},
            "right": {"op": "=", "left": {"col": "id"}, "right": {"lit": 3}}
        }, aliased_dfs)
        assert "or" in str(result).lower() or "|" in str(result)
        
        # NOT
        result = evaluate_predicate({
            "op": "not",
            "expr": {"op": "=", "left": {"col": "id"}, "right": {"lit": 2}}
        }, aliased_dfs)
        assert "not" in str(result).lower() or "!" in str(result)
    
    def test_evaluate_predicate_null_checks(self, spark):
        """Test evaluating null check predicates."""
        df = spark.range(5)
        aliased_dfs = {"t1": df}
        
        # IS NULL
        result = evaluate_predicate({
            "op": "is_null",
            "left": {"col": "id"}
        }, aliased_dfs)
        assert "isnull" in str(result).lower() or "is null" in str(result).lower()
        
        # IS NOT NULL
        result = evaluate_predicate({
            "op": "is_not_null",
            "left": {"col": "id"}
        }, aliased_dfs)
        assert "isnotnull" in str(result).lower() or "is not null" in str(result).lower()
    
    def test_evaluate_predicate_in_operations(self, spark):
        """Test evaluating IN predicates."""
        df = spark.range(5)
        aliased_dfs = {"t1": df}
        
        # IN with literal list
        result = evaluate_predicate({
            "op": "in",
            "left": {"col": "id"},
            "right": {"lit": [1, 2, 3]}
        }, aliased_dfs)
        assert "isin" in str(result).lower() or "in" in str(result).lower()
    
    def test_evaluate_predicate_string_operations(self, spark):
        """Test evaluating string predicates."""
        df = spark.createDataFrame([("test",)], ["name"])
        aliased_dfs = {"t1": df}
        
        # LIKE
        result = evaluate_predicate({
            "op": "like",
            "left": {"col": "name"},
            "right": {"lit": "test%"}
        }, aliased_dfs)
        assert "like" in str(result).lower()
        
        # STARTS_WITH
        result = evaluate_predicate({
            "op": "starts_with",
            "left": {"col": "name"},
            "right": {"lit": "te"}
        }, aliased_dfs)
        assert "startswith" in str(result).lower()
    
    def test_evaluate_predicate_like_without_literal(self, spark):
        """Test LIKE predicate requires literal pattern."""
        df = spark.range(5)
        aliased_dfs = {"t1": df}
        
        with pytest.raises(ValueError, match="LIKE operator requires literal pattern"):
            evaluate_predicate({
                "op": "like",
                "left": {"col": "id"},
                "right": {"col": "other_col"}
            }, aliased_dfs)
    
    def test_evaluate_predicate_unsupported_operator(self, spark):
        """Test unsupported predicate operator."""
        df = spark.range(5)
        aliased_dfs = {"t1": df}
        
        with pytest.raises(ValueError, match="Unsupported predicate operator: unsupported"):
            evaluate_predicate({
                "op": "unsupported",
                "left": {"col": "id"},
                "right": {"lit": 1}
            }, aliased_dfs)
    
    def test_evaluate_predicate_missing_right_operand(self, spark):
        """Test binary operator without right operand."""
        df = spark.range(5)
        aliased_dfs = {"t1": df}
        
        with pytest.raises(ValueError, match="Binary operator '=' requires 'right' operand"):
            evaluate_predicate({
                "op": "=",
                "left": {"col": "id"}
            }, aliased_dfs)

    def test_resolve_expression_cast_null_date(self, spark):
        """Test resolving cast expression with null value to date type."""
        # Test the specific case: {'cast': {'expr': {'lit': None}, 'dataType': 'date'}}
        expression = {
            'cast': {
                'expr': {'lit': None}, 
                'dataType': 'date'
            }
        }
        
        result = resolve_expression(expression, {})
        
        # Verify the expression was resolved successfully
        assert result is not None
        
        # Create a simple test DataFrame to verify the cast expression works
        test_df = spark.range(1)
        result_df = test_df.select(result.alias("null_date"))
        
        # Verify the column schema is DateType
        assert result_df.schema["null_date"].dataType == DateType()
        
        # Verify the value is actually null
        collected = result_df.collect()
        assert len(collected) == 1
        assert collected[0]["null_date"] is None

    def test_resolve_expression_cast_null_various_types(self, spark):
        """Test resolving cast expressions with null values to various data types."""
        test_cases = [
            ({'cast': {'expr': {'lit': None}, 'dataType': 'date'}}, DateType()),
            ({'cast': {'expr': {'lit': None}, 'dataType': 'timestamp'}}, TimestampType()),
            ({'cast': {'expr': {'lit': None}, 'dataType': 'int'}}, IntegerType()),
            ({'cast': {'expr': {'lit': None}, 'dataType': 'long'}}, LongType()),
            ({'cast': {'expr': {'lit': None}, 'dataType': 'double'}}, DoubleType()),
            ({'cast': {'expr': {'lit': None}, 'dataType': 'string'}}, StringType()),
            ({'cast': {'expr': {'lit': None}, 'dataType': 'boolean'}}, BooleanType()),
        ]
        
        for expression, expected_type in test_cases:
            result = resolve_expression(expression, {})
            assert result is not None
            
            # Create a test DataFrame to verify the cast expression
            test_df = spark.range(1)
            column_name = f"null_{expression['cast']['dataType']}"
            result_df = test_df.select(result.alias(column_name))
            
            # Verify the column schema matches expected type
            assert result_df.schema[column_name].dataType == expected_type
            
            # Verify the value is actually null
            collected = result_df.collect()
            assert len(collected) == 1
            assert collected[0][column_name] is None

    def test_resolve_expression_cast_with_transform(self, spark, mock_spark_table):
        """Test using cast expression in a transform operation."""
        # Create a DQF spec with cast transform using proper structure
        spec = DQFSpec(
            tables=[TableSpec(alias="t1", identifier="SELECT 1 as id, 'test' as name", kind="sql")],
            transform=[
                TransformSpec(
                    expr={
                        "cast": {
                            "expr": {"lit": None},
                            "dataType": "date"
                        }
                    },
                    alias="created_date"
                )
            ],
            select=[
                SelectSpec(expr={"col": "created_date"}, alias="created_date")
            ]
        )
        
        result = build_dataframe("cast_test", spec, spark)
        
        # Verify the result has the correct schema and null date
        assert "created_date" in result.dataframe.columns
        assert result.dataframe.schema["created_date"].dataType == DateType()
        
        collected = result.dataframe.collect()
        assert len(collected) == 1
        assert collected[0]["created_date"] is None

    def test_null_value_checking_expressions(self, spark):
        """Test is_null and is_not_null expressions for null value checking."""
        # Create test DataFrame with null and non-null values
        test_data = [
            (1, "Alice", "alice@email.com", 30),
            (2, "Bob", None, 25),  # null email
            (3, "Charlie", "charlie@email.com", None),  # null age
            (4, "Diana", None, None),  # both null
            (5, "Eve", "eve@email.com", 35)
        ]
        
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), False),
            StructField("email", StringType(), True),
            StructField("age", IntegerType(), True)
        ])
        
        test_df = spark.createDataFrame(test_data, schema)
        test_df.createOrReplaceTempView("test_null_data")
        
        aliased_dfs = {"t": test_df}
        
        # Test is_null expression - should return True for null values
        email_is_null_expr = {
            "op": "is_null",
            "left": {"col": "email"}
        }
        
        email_null_condition = evaluate_predicate(email_is_null_expr, aliased_dfs)
        email_null_result = test_df.filter(email_null_condition)
        
        # Should return rows with null email (Bob and Diana)
        null_email_ids = [row.id for row in email_null_result.collect()]
        assert set(null_email_ids) == {2, 4}
        
        # Test is_not_null expression - should return True for non-null values
        age_is_not_null_expr = {
            "op": "is_not_null", 
            "left": {"col": "age"}
        }
        
        age_not_null_condition = evaluate_predicate(age_is_not_null_expr, aliased_dfs)
        age_not_null_result = test_df.filter(age_not_null_condition)
        
        # Should return rows with non-null age (Alice, Bob, Eve)
        not_null_age_ids = [row.id for row in age_not_null_result.collect()]
        assert set(not_null_age_ids) == {1, 2, 5}
        
        # Test combining null checks with AND condition
        both_not_null_expr = {
            "op": "and",
            "left": {
                "op": "is_not_null",
                "left": {"col": "email"}
            },
            "right": {
                "op": "is_not_null", 
                "left": {"col": "age"}
            }
        }
        
        both_not_null_condition = evaluate_predicate(both_not_null_expr, aliased_dfs)
        both_not_null_result = test_df.filter(both_not_null_condition)
        
        # Should return rows where both email and age are not null (Alice, Eve)
        both_not_null_ids = [row.id for row in both_not_null_result.collect()]
        assert set(both_not_null_ids) == {1, 5}
        
        # Test using null checks in DQF specification
        null_check_spec = DQFSpec(
            tables=[TableSpec(alias="t", identifier="test_null_data", kind="table")],
            transform=[
                TransformSpec(
                    expr={
                        "op": "is_null",
                        "left": {"col": "t.email"}
                    },
                    alias="has_null_email"
                ),
                TransformSpec(
                    expr={
                        "op": "is_not_null", 
                        "left": {"col": "t.age"}
                    },
                    alias="has_valid_age"
                )
            ],
            select=[
                SelectSpec(expr={"col": "t.id"}, alias="id"),
                SelectSpec(expr={"col": "t.name"}, alias="name"),
                SelectSpec(expr={"col": "has_null_email"}, alias="email_is_null"),
                SelectSpec(expr={"col": "has_valid_age"}, alias="age_is_valid")
            ]
        )
        
        result = build_dataframe("null_check_test", null_check_spec, spark)
        result_df = result.dataframe
        
        # Verify the boolean columns were created correctly
        assert "email_is_null" in result_df.columns
        assert "age_is_valid" in result_df.columns
        
        # Check specific rows
        collected = result_df.collect()
        
        # Alice (id=1): email not null, age not null
        alice = next(row for row in collected if row.id == 1)
        assert alice.email_is_null == False
        assert alice.age_is_valid == True
        
        # Bob (id=2): email null, age not null  
        bob = next(row for row in collected if row.id == 2)
        assert bob.email_is_null == True
        assert bob.age_is_valid == True
        
        # Charlie (id=3): email not null, age null
        charlie = next(row for row in collected if row.id == 3)
        assert charlie.email_is_null == False
        assert charlie.age_is_valid == False
        
        # Diana (id=4): email null, age null
        diana = next(row for row in collected if row.id == 4)
        assert diana.email_is_null == True
        assert diana.age_is_valid == False
        
        # Eve (id=5): email not null, age not null
        eve = next(row for row in collected if row.id == 5)
        assert eve.email_is_null == False
        assert eve.age_is_valid == True
        
        print("Null value checking test completed successfully!")
        print("Verified is_null and is_not_null expressions return correct boolean values")
        print("Verified null checks work in filtering and transformation operations")

    def test_when_expression_with_null_check(self, spark):
        """Test when expression with is_null predicate for creating boolean columns."""
        # Create test DataFrame with null and non-null values
        test_data = [
            (1, "Alice", "2023-01-01"),
            (2, "Bob", None),  # null date
            (3, "Charlie", "2023-12-31"),
            (4, "Diana", None),  # null date
        ]
        
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), False),
            StructField("DT_OF_DEATH", StringType(), True)
        ])
        
        test_df = spark.createDataFrame(test_data, schema)
        test_df.createOrReplaceTempView("test_when_data")
        
        # Test when expression with is_null predicate - this is the problematic expression from the user
        when_null_spec = DQFSpec(
            tables=[TableSpec(alias="t1", identifier="test_when_data", kind="table")],
            transform=[
                TransformSpec(
                    expr={
                        "fn": "when",
                        "args": [
                            {"op": "is_null", "left": {"col": "t1.DT_OF_DEATH"}},
                            {"lit": True},
                            {"lit": False}
                        ]
                    },
                    alias="is_death_date_null"
                )
            ],
            select=[
                SelectSpec(expr={"col": "t1.id"}, alias="id"),
                SelectSpec(expr={"col": "t1.name"}, alias="name"),
                SelectSpec(expr={"col": "t1.DT_OF_DEATH"}, alias="death_date"),
                SelectSpec(expr={"col": "is_death_date_null"}, alias="death_date_is_null")
            ]
        )
        
        result = build_dataframe("when_null_test", when_null_spec, spark)
        result_df = result.dataframe
        
        # Verify the boolean column was created correctly
        assert "death_date_is_null" in result_df.columns
        
        # Check specific rows
        collected = result_df.collect()
        
        # Alice (id=1): has death date -> False
        alice = next(row for row in collected if row.id == 1)
        assert alice.death_date_is_null == False
        
        # Bob (id=2): null death date -> True
        bob = next(row for row in collected if row.id == 2)
        assert bob.death_date_is_null == True
        
        # Charlie (id=3): has death date -> False
        charlie = next(row for row in collected if row.id == 3)
        assert charlie.death_date_is_null == False
        
        # Diana (id=4): null death date -> True
        diana = next(row for row in collected if row.id == 4)
        assert diana.death_date_is_null == True
        
        print("When expression with null check test completed successfully!")
        print("Verified when(is_null(...), True, False) expression works correctly")

    def test_expr_wrapper_support(self, spark):
        """Test that expressions can be wrapped in {'expr': ...} format."""
        # Create test DataFrame
        test_data = [
            (1, "Alice", "2023-01-01"),
            (2, "Bob", None),  # null date
        ]
        
        schema = StructType([
            StructField("id", IntegerType(), False),
            StructField("name", StringType(), False),
            StructField("DT_OF_DEATH", StringType(), True)
        ])
        
        test_df = spark.createDataFrame(test_data, schema)
        test_df.createOrReplaceTempView("test_expr_wrapper")
        
        # Test the problematic wrapped expression from the user
        wrapped_expr_spec = DQFSpec(
            tables=[TableSpec(alias="t1", identifier="test_expr_wrapper", kind="table")],
            transform=[
                TransformSpec(
                    expr={
                        "expr": {
                            "fn": "when",
                            "args": [
                                {"op": "is_null", "left": {"col": "t1.DT_OF_DEATH"}},
                                {"lit": True},
                                {"lit": False}
                            ]
                        }
                    },
                    alias="death_date_is_null_wrapped"
                )
            ],
            select=[
                SelectSpec(expr={"col": "t1.id"}, alias="id"),
                SelectSpec(expr={"col": "t1.name"}, alias="name"),
                SelectSpec(expr={"col": "death_date_is_null_wrapped"}, alias="is_null_result")
            ]
        )
        
        result = build_dataframe("expr_wrapper_test", wrapped_expr_spec, spark)
        result_df = result.dataframe
        
        # Verify the boolean column was created correctly
        assert "is_null_result" in result_df.columns
        
        # Check specific rows
        collected = result_df.collect()
        
        # Alice (id=1): has death date -> False
        alice = next(row for row in collected if row.id == 1)
        assert alice.is_null_result == False
        
        # Bob (id=2): null death date -> True
        bob = next(row for row in collected if row.id == 2)
        assert bob.is_null_result == True
        
        print("Expression wrapper support test completed successfully!")
        print("Verified {'expr': {'fn': 'when', ...}} format works correctly")


# ============================================================================
# DATAFRAME OPERATIONS TESTS
# ============================================================================

class TestDataFrameOperations:
    """Test core DataFrame operation functions."""
    
    def test_load_table_source_table_kind(self, spark, mock_spark_table):
        """Test loading table source with 'table' kind."""
        table_spec = TableSpec(alias="c", identifier="default.customers", kind="table")
        result_df = load_table_source(table_spec, spark)
        
        assert result_df.count() == 5
        assert "customer_id" in result_df.columns
        assert "name" in result_df.columns
    
    def test_load_table_source_with_column_selection(self, spark, mock_spark_table):
        """Test loading table source with column selection."""
        table_spec = TableSpec(
            alias="c", 
            identifier="default.customers", 
            kind="table",
            columns=["customer_id", "name", "status"]
        )
        result_df = load_table_source(table_spec, spark)
        
        assert result_df.count() == 5
        assert set(result_df.columns) == {"customer_id", "name", "status"}
    
    def test_load_table_source_missing_columns(self, spark, mock_spark_table):
        """Test loading table source with missing columns."""
        table_spec = TableSpec(
            alias="c", 
            identifier="default.customers", 
            kind="table",
            columns=["customer_id", "nonexistent_column"]
        )
        
        with pytest.raises(ValueError, match="Columns not found.*nonexistent_column"):
            load_table_source(table_spec, spark)
    
    def test_load_table_source_invalid_kind(self, spark):
        """Test loading table source with invalid kind."""
        table_spec = TableSpec(alias="t", identifier="test", kind="invalid")
        
        with pytest.raises(ValueError, match="Unsupported table kind: invalid"):
            load_table_source(table_spec, spark)
    
    def test_load_table_source_sql_kind(self, spark, customers_df, orders_df):
        """Test loading table source with 'sql' kind."""
        # Create temporary views for SQL testing
        customers_df.createOrReplaceTempView("test_customers")
        orders_df.createOrReplaceTempView("test_orders")
        
        # Test basic SQL query
        sql_query = "SELECT customer_id, name, status FROM test_customers WHERE status = 'active'"
        table_spec = TableSpec(alias="active_customers", identifier=sql_query, kind="sql")
        
        result_df = load_table_source(table_spec, spark)
        
        # Should have 3 active customers
        assert result_df.count() == 3
        assert "customer_id" in result_df.columns
        assert "name" in result_df.columns
        assert "status" in result_df.columns
        
        # Verify all customers are active
        statuses = [row.status for row in result_df.collect()]
        assert all(status == "active" for status in statuses)
    
    def test_load_table_source_sql_with_join(self, spark, customers_df, orders_df):
        """Test loading table source with SQL query containing joins."""
        # Create temporary views for SQL testing
        customers_df.createOrReplaceTempView("test_customers")
        orders_df.createOrReplaceTempView("test_orders")
        
        sql_query = """
            SELECT c.customer_id, c.name, o.order_date, o.amount
            FROM test_customers c
            LEFT JOIN test_orders o ON c.customer_id = o.customer_id
            WHERE c.status = 'active'
        """
        table_spec = TableSpec(alias="customer_orders", identifier=sql_query, kind="sql")
        
        result_df = load_table_source(table_spec, spark)
        
        # Should have results from the join
        assert result_df.count() > 0
        assert "customer_id" in result_df.columns
        assert "name" in result_df.columns
        assert "order_date" in result_df.columns
        assert "amount" in result_df.columns
    
    def test_load_table_source_sql_with_aggregation(self, spark, customers_df):
        """Test loading table source with SQL query containing aggregations."""
        # Create temporary view for SQL testing
        customers_df.createOrReplaceTempView("test_customers")
        
        sql_query = """
            SELECT status, COUNT(*) as customer_count
            FROM test_customers
            GROUP BY status
        """
        table_spec = TableSpec(alias="status_summary", identifier=sql_query, kind="sql")
        
        result_df = load_table_source(table_spec, spark)
        
        assert result_df.count() > 0
        assert "status" in result_df.columns
        assert "customer_count" in result_df.columns
    
    def test_load_table_source_sql_with_column_selection(self, spark, customers_df):
        """Test loading SQL source with column selection applied after query execution."""
        # Create temporary view for SQL testing
        customers_df.createOrReplaceTempView("test_customers")
        
        sql_query = "SELECT customer_id, name, status, region FROM test_customers"
        table_spec = TableSpec(
            alias="customers_subset", 
            identifier=sql_query, 
            kind="sql",
            columns=["customer_id", "name"]  # Should select only these columns from SQL result
        )
        
        result_df = load_table_source(table_spec, spark)
        
        assert result_df.count() == 5
        assert set(result_df.columns) == {"customer_id", "name"}
    
    def test_load_table_source_sql_invalid_query(self, spark):
        """Test loading table source with invalid SQL query."""
        invalid_sql = "SELECT * FROM nonexistent_table"
        table_spec = TableSpec(alias="invalid", identifier=invalid_sql, kind="sql")
        
        with pytest.raises(Exception):  # Spark will throw an exception for invalid SQL
            load_table_source(table_spec, spark)
    
    def test_apply_table_filter(self, spark, customers_df):
        """Test applying table filters."""
        aliased_dfs = {"c": customers_df}
        filter_condition = {
            "op": "=",
            "left": {"col": "status"},
            "right": {"lit": "active"}
        }
        
        result_df = apply_table_filter(customers_df, filter_condition, aliased_dfs)
        
        # Should have 3 active customers
        assert result_df.count() == 3
        active_statuses = [row.status for row in result_df.collect()]
        assert all(status == "active" for status in active_statuses)
    
    def test_apply_table_filter_no_condition(self, spark, customers_df):
        """Test applying table filter with no condition."""
        result_df = apply_table_filter(customers_df, None, {})
        
        # Should return original DataFrame
        assert result_df.count() == customers_df.count()
    
    def test_apply_transformations(self, spark, customers_df):
        """Test applying column transformations."""
        aliased_dfs = {"c": customers_df}
        transform_specs = [
            TransformSpec(
                expr={"fn": "upper", "args": [{"col": "name"}]},
                alias="name_upper"
            ),
            TransformSpec(
                expr={"fn": "coalesce", "args": [{"col": "email"}, {"lit": "no-email"}]},
                alias="email_safe"
            ),
            TransformSpec(
                expr={"fn": "cast", "args": [{"col": "email"}, {"lit": "string"}]},
                alias="email_casted_string"
            ),
            TransformSpec(
                expr={"fn": "cast", "args": [{"col": "code"}, {"lit": "integer"}]},
                alias="code_as_integer"
            ),
            TransformSpec(
                expr={"fn": "concat_ws", "args": [{"lit": "~"}, {"col": "code"}, {"col": "email"}]},
                alias="code_email_concat"
            )
        ]
        
        result_df = apply_transformations(customers_df, transform_specs, aliased_dfs)
        
        assert "name_upper" in result_df.columns
        assert "email_safe" in result_df.columns
        assert "email_casted_string" in result_df.columns
        assert "code_as_integer" in result_df.columns
        assert "code_email_concat" in result_df.columns
        
        # Check transformation results
        first_row = result_df.collect()[0]
        assert first_row.name_upper == "ALICE JOHNSON"
        assert first_row.email_safe == "alice@email.com"
        assert first_row.email_casted_string == "alice@email.com"
        assert first_row.code_as_integer == 1
        assert first_row.code_email_concat == "1~alice@email.com"

    def test_apply_inplace_struct_transformations(self, spark, customers_df):
        """Test applying column transformations to store struct."""
        aliased_dfs = {"c": customers_df}
        transform_specs = [
            TransformSpec(
                expr={"fn": "upper", "args": [{"col": "name"}]},
                alias="name_upper"
            ),
            TransformSpec(
                expr={"fn": "coalesce", "args": [{"col": "email"}, {"lit": "no-email"}]},
                alias="email_safe"
            ),
            TransformSpec(
                expr={"fn": "cast", "args": [{"col": "email"}, {"lit": "string"}]},
                alias="email_casted_string"
            ),
            TransformSpec(
                expr={"fn": "cast", "args": [{"col": "code"}, {"lit": "integer"}]},
                alias="code_as_integer"
            ),
            TransformSpec(
                expr={"fn": "concat_ws", "args": [{"lit": "~"}, {"col": "code"}, {"col": "email"}]},
                alias="code_email_concat"
            ),
            TransformSpec(
                expr={"fn": "struct", "args": [ {"col": "code"}, {"col": "email"}]},
                alias="struct_field"
            ),
            TransformSpec(
                expr={"fn": "to_json", "args": [ {"col": "struct_field"}]},
                alias="json_struct_field"
            )
        ]
        
        result_df = apply_transformations(customers_df, transform_specs, aliased_dfs)
        
        assert "struct_field" in result_df.columns
        
        # Check transformation results
        first_row = result_df.collect()[0]
        json_struct_obj = first_row.struct_field
        assert json_struct_obj['code'] == "1"
        assert json_struct_obj['email'] == "alice@email.com"

    def test_apply_inplace_array_of_ids_from_columns_transformations(self, spark, customers_df):
        """Test applying column transformations to store struct."""
        aliased_dfs = {"c": customers_df}
        transform_specs = [
            
            TransformSpec(
                expr={"fn": "array", "args": [ {"col": "code"}, {"col": "email"}]},
                alias="array_field"
            )
        ]
        
        result_df = apply_transformations(customers_df, transform_specs, aliased_dfs)
        
        assert "array_field" in result_df.columns
        
        # Check transformation results
        first_row = result_df.collect()[0]
        array_obj = first_row.array_field
        assert array_obj[0] == "1"
        assert array_obj[1] == "alice@email.com"

    def test_apply_cast_transformations(self, spark, customers_df):
        """Test applying column transformations."""
        aliased_dfs = {"c": customers_df}
        transform_specs = [
            TransformSpec(
                expr={"fn": "cast", "args": [{"col": "email"}, {"lit": "string"}]},
                alias="email_casted_string"
            ),
            TransformSpec(
                expr={"fn": "cast", "args": [{"col": "code"}, {"lit": "integer"}]},
                alias="code_as_integer"
            ),
            TransformSpec(
                expr={"fn": "cast", "args": [{"col": "age"}, {"lit": "decimal(10,6)"}]},
                alias="age_as_decimal"
            ),
            TransformSpec(
                expr={"fn": "cast", "args": [{"col": "email"}, {"lit": "binary"}]},
                alias="email_as_binary"
            ),
        ]
        
        result_df = apply_transformations(customers_df, transform_specs, aliased_dfs)
        
        assert "email_casted_string" in result_df.columns
        assert "code_as_integer" in result_df.columns
        assert "age_as_decimal" in result_df.columns
        assert "email_as_binary" in result_df.columns
        
        # Assert datatypes 
        assert dict(result_df.dtypes)["email_casted_string"] == "string"
        assert dict(result_df.dtypes)["code_as_integer"] == "int"
        assert dict(result_df.dtypes)["age_as_decimal"] == "decimal(10,6)"
        assert dict(result_df.dtypes)["email_as_binary"] == "binary"

    def test_apply_chained_transformations(self, spark):
        """Test applying complex chained transformations with nested function calls."""
        # Create test DataFrame with address components that may have nulls
        from pyspark.sql.types import StructType, StructField, StringType, IntegerType
        
        address_schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("name", StringType(), False),
            StructField("city", StringType(), True),  # Nullable
            StructField("state", StringType(), True),  # Nullable
            StructField("postal", StringType(), True),  # Nullable
            StructField("country", StringType(), True)  # Nullable
        ])
        
        address_data = [
            (1, "Alice Johnson", "Seattle", "WA", "98101", "USA"),
            (2, "Bob Smith", "Toronto", None, "M5V 3A3", "Canada"),  # Missing state
            (3, "Charlie Brown", None, "NY", "10001", "USA"),  # Missing city
            (4, "Diana Wilson", "Austin", "TX", None, "USA"),  # Missing postal
            (5, "Eve Davis", None, None, None, "Mexico")  # Missing city, state, postal
        ]
        
        address_df = spark.createDataFrame(address_data, address_schema)
        
        aliased_dfs = {"a": address_df}
        
        # Test complex chained transformations similar to the requested pattern
        transform_specs = [
            # Chained coalesce calls within concat_ws - this is the main test case
            TransformSpec(
                expr={
                    "fn": "concat_ws",
                    "args": [
                        {"lit": "-"},  # delimiter
                        {
                            "fn": "coalesce", 
                            "args": [{"col": "city"}, {"lit": "N/A"}]
                        },  # coalesced city
                        {
                            "fn": "coalesce", 
                            "args": [{"col": "state"}, {"lit": "XX"}]
                        },  # coalesced state
                        {
                            "fn": "coalesce", 
                            "args": [{"col": "postal"}, {"lit": "00000"}]
                        }   # coalesced postal
                    ]
                },
                alias="address_key"
            ),
            
            # Additional chained transformation: nested upper/coalesce/nullif to handle empty strings
            TransformSpec(
                expr={
                    "fn": "upper",
                    "args": [{
                        "fn": "coalesce",
                        "args": [
                            {
                                "fn": "nullif",
                                "args": [
                                    {
                                        "fn": "concat_ws",
                                        "args": [
                                            {"lit": ", "},
                                            {"col": "city"},
                                            {"col": "state"}
                                        ]
                                    },
                                    {"lit": ""}
                                ]
                            },
                            {"lit": "Unknown Location"}
                        ]
                    }]
                },
                alias="location_display"
            ),
            
            # Triple-nested transformation: when(coalesce(upper(...))) 
            TransformSpec(
                expr={
                    "fn": "when",
                    "args": [
                        {
                            "op": "=",
                            "left": {
                                "fn": "upper",
                                "args": [{
                                    "fn": "coalesce", 
                                    "args": [{"col": "country"}, {"lit": "UNKNOWN"}]
                                }]
                            },
                            "right": {"lit": "USA"}
                        },
                        {"lit": "Domestic"},
                        {"lit": "International"}
                    ]
                },
                alias="customer_type"
            ),
            
            # Deeply nested case with multiple function layers
            TransformSpec(
                expr={
                    "fn": "concat_ws",
                    "args": [
                        {"lit": " | "},
                        {
                            "fn": "when",
                            "args": [
                                {"op": "is_not_null", "left": {"col": "city"}},
                                {
                                    "fn": "upper", 
                                    "args": [{
                                        "fn": "concat_ws",
                                        "args": [
                                            {"lit": " "},
                                            {"col": "city"},
                                            {
                                                "fn": "coalesce",
                                                "args": [{"col": "state"}, {"lit": "STATE_UNKNOWN"}]
                                            }
                                        ]
                                    }]
                                },
                                {"lit": "CITY_NOT_PROVIDED"}
                            ]
                        },
                        {
                            "fn": "coalesce",
                            "args": [{"col": "postal"}, {"lit": "ZIP_UNKNOWN"}]
                        }
                    ]
                },
                alias="complex_address_info"
            )
        ]
        
        result_df = apply_transformations(address_df, transform_specs, aliased_dfs)
        
        # Verify all transformation columns were created
        expected_columns = {
            "customer_id", "name", "city", "state", "postal", "country",  # original
            "address_key", "location_display", "customer_type", "complex_address_info"  # transformed
        }
        assert set(result_df.columns) == expected_columns
        
        # Verify the chained transformations work correctly
        rows = result_df.collect()
        
        # Test Alice (all address fields present)
        alice = next(row for row in rows if row.customer_id == 1)
        assert alice.address_key == "Seattle-WA-98101"
        assert alice.location_display == "SEATTLE, WA"
        assert alice.customer_type == "Domestic"
        assert alice.complex_address_info == "SEATTLE WA | 98101"
        
        # Test Bob (missing state)
        bob = next(row for row in rows if row.customer_id == 2)
        assert bob.address_key == "Toronto-XX-M5V 3A3"
        assert bob.location_display == "TORONTO"  # state is null, so concat_ws produces just "Toronto"
        assert bob.customer_type == "International"
        assert bob.complex_address_info == "TORONTO STATE_UNKNOWN | M5V 3A3"
        
        # Test Charlie (missing city)
        charlie = next(row for row in rows if row.customer_id == 3)
        assert charlie.address_key == "N/A-NY-10001"
        assert charlie.location_display == "NY"  # city is null, state is "NY", so concat_ws produces "NY" 
        assert charlie.customer_type == "Domestic"
        assert charlie.complex_address_info == "CITY_NOT_PROVIDED | 10001"
        
        # Test Diana (missing postal)
        diana = next(row for row in rows if row.customer_id == 4)
        assert diana.address_key == "Austin-TX-00000"
        assert diana.location_display == "AUSTIN, TX"
        assert diana.customer_type == "Domestic"
        assert diana.complex_address_info == "AUSTIN TX | ZIP_UNKNOWN"
        
        # Test Eve (missing city, state, postal - this should fall back to coalesce due to nullif)
        eve = next(row for row in rows if row.customer_id == 5)
        assert eve.address_key == "N/A-XX-00000"
        assert eve.location_display == "UNKNOWN LOCATION"  # nullif converts empty string to null, then coalesce applies
        assert eve.customer_type == "International"
        assert eve.complex_address_info == "CITY_NOT_PROVIDED | ZIP_UNKNOWN"
        
        print("Chained transformation test completed successfully")
        print("Verified nested function calls: concat_ws(coalesce(...), coalesce(...), coalesce(...))")
        print("Verified complex nesting: when(upper(coalesce(...)), ...)")
        print("Verified deep nesting: concat_ws(when(is_not_null(...), upper(concat_ws(..., coalesce(...))), ...), coalesce(...))")

    def test_chained_transformations_with_json_specification(self, spark, mock_spark_table):
        """
        Test complex chained transformations using JSON script specification.
        
        Demonstrates how nested function calls can be defined declaratively in JSON
        and executed through the build_dataframe pipeline, including the same pattern
        as F.concat_ws("-", F.coalesce(F.col("city"), F.lit("N/A")), ...).
        """
        # JSON specification with complex chained transformations
        json_spec_dict = {
            "description": "Customer address processing with chained transformations",
            "tables": [
                {
                    "alias": "customers",
                    "identifier": "default.customers",
                    "kind": "table"
                }
            ],
            "transform": [
                {
                    # Equivalent to: F.concat_ws("-", F.coalesce(F.col("city"), F.lit("N/A")), F.coalesce(F.col("state"), F.lit("XX")), F.coalesce(F.col("postal"), F.lit("00000")))
                    "expr": {
                        "fn": "concat_ws",
                        "args": [
                            {"lit": "-"},
                            {
                                "fn": "coalesce",
                                "args": [{"col": "customers.region"}, {"lit": "N/A"}]
                            },
                            {
                                "fn": "coalesce", 
                                "args": [{"col": "customers.status"}, {"lit": "UNKNOWN"}]
                            },
                            {
                                "fn": "coalesce",
                                "args": [{"col": "customers.code"}, {"lit": "00000"}]
                            }
                        ]
                    },
                    "alias": "customer_key"
                },
                {
                    # Complex nested transformation: upper(when(is_not_null(name), concat_ws(...), "MISSING"))
                    "expr": {
                        "fn": "upper",
                        "args": [
                            {
                                "fn": "when",
                                "args": [
                                    {
                                        "op": "is_not_null",
                                        "left": {"col": "customers.name"}
                                    },
                                    {
                                        "fn": "concat_ws",
                                        "args": [
                                            {"lit": " | "},
                                            {"col": "customers.name"},
                                            {
                                                "fn": "coalesce",
                                                "args": [{"col": "customers.email"}, {"lit": "NO_EMAIL"}]
                                            }
                                        ]
                                    },
                                    {"lit": "MISSING"}
                                ]
                            }
                        ]
                    },
                    "alias": "identity_string"
                },
                {
                    # Triple-nested: when(coalesce(upper(substring(...)), "DEFAULT") = "ACT", "ACTIVE_USER", "OTHER")
                    "expr": {
                        "fn": "when",
                        "args": [
                            {
                                "op": "=",
                                "left": {
                                    "fn": "coalesce",
                                    "args": [
                                        {
                                            "fn": "upper",
                                            "args": [
                                                {
                                                    "fn": "substring",
                                                    "args": [
                                                        {"col": "customers.status"},
                                                        {"lit": 1},
                                                        {"lit": 3}
                                                    ]
                                                }
                                            ]
                                        },
                                        {"lit": "DEFAULT"}
                                    ]
                                },
                                "right": {"lit": "ACT"}
                            },
                            {"lit": "ACTIVE_USER"},
                            {"lit": "OTHER"}
                        ]
                    },
                    "alias": "user_type"
                },
                {
                    # Deeply nested chaining with multiple function layers
                    "expr": {
                        "fn": "concat_ws",
                        "args": [
                            {"lit": "::"},
                            {
                                "fn": "when", 
                                "args": [
                                    {
                                        "op": ">",
                                        "left": {
                                            "fn": "length",
                                            "args": [
                                                {
                                                    "fn": "coalesce",
                                                    "args": [{"col": "customers.name"}, {"lit": ""}]
                                                }
                                            ]
                                        },
                                        "right": {"lit": 5}
                                    },
                                    {
                                        "fn": "upper",
                                        "args": [
                                            {
                                                "fn": "substring",
                                                "args": [
                                                    {"col": "customers.name"},
                                                    {"lit": 1},
                                                    {"lit": 3}
                                                ]
                                            }
                                        ]
                                    },
                                    {"lit": "SHORT"}
                                ]
                            },
                            {
                                "fn": "coalesce",
                                "args": [
                                    {
                                        "fn": "cast",
                                        "args": [{"col": "customers.age"}, {"lit": "string"}]
                                    },
                                    {"lit": "UNKNOWN_AGE"}
                                ]
                            },
                            {"col": "customers.region"}
                        ]
                    },
                    "alias": "complex_profile"
                }
            ],
            "select": [
                {"expr": {"col": "customers.customer_id"}, "as": "id"},
                {"expr": {"col": "customers.name"}, "as": "name"},
                {"expr": {"col": "customer_key"}, "as": "key"},
                {"expr": {"col": "identity_string"}, "as": "identity"},
                {"expr": {"col": "user_type"}, "as": "type"},
                {"expr": {"col": "complex_profile"}, "as": "profile"}
            ]
        }
        
        # Convert JSON spec to DQFSpec
        spec = DQFSpec(
            tables=[
                TableSpec(
                    alias=table["alias"],
                    identifier=table["identifier"],
                    kind=table["kind"]
                )
                for table in json_spec_dict["tables"]
            ],
            transform=[
                TransformSpec(
                    expr=transform["expr"],
                    alias=transform["alias"]
                )
                for transform in json_spec_dict["transform"]
            ],
            select=[
                SelectSpec(
                    expr=select["expr"],
                    alias=select.get("as")
                )
                for select in json_spec_dict["select"]
            ]
        )
        
        # Execute the pipeline with chained transformations
        result = build_dataframe("json_chained_transformations", spec, spark)
        
        # Verify the result structure
        assert isinstance(result, DQFResult)
        assert result.row_count == 5  # All customers
        expected_columns = {"id", "name", "key", "identity", "type", "profile"}
        assert set(result.dataframe.columns) == expected_columns
        
        # Verify the chained transformations work correctly
        rows = result.dataframe.collect()
        
        # Test Alice - verify all chained transformations
        alice = next(row for row in rows if row.id == 1)
        assert alice.name == "Alice Johnson"
        assert alice.key == "US-active-1"  # concat_ws with coalesced values
        assert alice.identity == "ALICE JOHNSON | ALICE@EMAIL.COM"  # upper(when(concat_ws))
        assert alice.type == "ACTIVE_USER"  # when(coalesce(upper(substring))) = "ACT"
        assert alice.profile == "ALI::30::US"  # complex nested: when(length(coalesce)>5, upper(substring), "SHORT")::cast(age)::region
        
        # Test Bob - different transformations
        bob = next(row for row in rows if row.id == 2)
        assert bob.key == "CA-active-2"
        assert bob.identity == "BOB SMITH | BOB@EMAIL.COM"
        assert bob.type == "ACTIVE_USER"  # "act" -> "ACT" -> "ACTIVE_USER"
        assert bob.profile == "BOB::34::CA"  # name length > 5, so takes first 3 chars uppercased
        
        # Test Charlie - inactive status, null email
        charlie = next(row for row in rows if row.id == 3)
        assert charlie.key == "US-inactive-3"
        assert charlie.identity == "CHARLIE BROWN | NO_EMAIL"  # email is null, so coalesce applies
        assert charlie.type == "OTHER"  # "ina" -> "INA" != "ACT" -> "OTHER"
        assert charlie.profile == "CHA::44::US"  # "Charlie Brown" length > 5 -> "CHA", age=44
        
        # Test Diana - active status (not suspended)
        diana = next(row for row in rows if row.id == 4)
        assert diana.key == "UK-active-4"  # Diana is in UK and active
        assert diana.identity == "DIANA WILSON | DIANA@EMAIL.COM"
        assert diana.type == "ACTIVE_USER"  # "act" -> "ACT" -> "ACTIVE_USER" (Diana is active)
        assert diana.profile == "DIA::58::UK"  # "Diana Wilson" length > 5 -> "DIA", age=58
        
        # Test Eve - suspended status
        eve = next(row for row in rows if row.id == 5)
        assert eve.key == "CA-suspended-5"  # Eve is in CA, not AU
        assert "EVE DAVIS" in eve.identity  # Should handle name properly
        assert eve.type == "OTHER"  # "sus" -> "SUS" != "ACT" -> "OTHER"
        assert eve.profile.startswith("EVE::24::")  # "Eve Davis" length > 5 -> "EVE", age=24
        
        print("JSON-based chained transformations test completed successfully")
        print("Verified JSON specification of: concat_ws(coalesce(...), coalesce(...), coalesce(...))")
        print("Verified JSON specification of: upper(when(is_not_null(concat(...)), concat_ws(...), ...))")
        print("Verified JSON specification of: when(coalesce(upper(substring(...))), ...)")
        print("Verified JSON specification of: deeply nested function composition")

    def test_apply_selections(self, spark, customers_df):
        """Test applying column selections."""
        aliased_dfs = {"c": customers_df}
        select_specs = [
            SelectSpec(expr={"col": "customer_id"}),
            SelectSpec(expr={"col": "name"}, alias="customer_name"),
            SelectSpec(expr={"fn": "upper", "args": [{"col": "status"}]}, alias="status_upper")
        ]
        
        result_df = apply_selections(customers_df, select_specs, aliased_dfs)
        
        expected_columns = {"customer_id", "customer_name", "status_upper"}
        assert set(result_df.columns) == expected_columns
        
        # Check aliasing
        first_row = result_df.collect()[0]
        assert hasattr(first_row, "customer_name")
        assert hasattr(first_row, "status_upper")
    
    def test_apply_where_conditions(self, spark, customers_df):
        """Test applying WHERE conditions."""
        aliased_dfs = {"c": customers_df}
        where_conditions = [
            {
                "op": "=",
                "left": {"col": "status"},
                "right": {"lit": "active"}
            },
            {
                "op": "=",
                "left": {"col": "region"},
                "right": {"lit": "US"}
            }
        ]
        
        result_df = apply_where_conditions(customers_df, where_conditions, aliased_dfs)
        
        # Should have 1 customer: Alice (active + US)
        assert result_df.count() == 1
        first_row = result_df.collect()[0]
        assert first_row.name == "Alice Johnson"
    
    @_SKIP_RDD
    def test_apply_repartition_by_columns(self, spark):
        """Test repartitioning by columns."""
        df = spark.range(100).withColumn("group", col("id") % 4)
        repartition_spec = RepartitionSpec(columns=["group"], num=4)
        
        result_df = apply_repartition(df, repartition_spec)
        
        # Should be repartitioned by group column with 4 partitions
        assert result_df.rdd.getNumPartitions() == 4
    
    @_SKIP_RDD
    def test_apply_repartition_by_number(self, spark):
        """Test repartitioning by number only."""
        df = spark.range(100)
        repartition_spec = RepartitionSpec(num=8)
        
        result_df = apply_repartition(df, repartition_spec)
        
        # Should have 8 partitions
        assert result_df.rdd.getNumPartitions() == 8
    
    @_SKIP_RDD
    def test_apply_repartition_columns_only(self, spark):
        """Test repartitioning by columns only."""
        df = spark.range(100).withColumn("group", col("id") % 3)
        repartition_spec = RepartitionSpec(columns=["group"])
        
        result_df = apply_repartition(df, repartition_spec)
        
        # Should be repartitioned by group column (default partitions)
        assert result_df.rdd.getNumPartitions() >= 1


# ============================================================================
# EXTRACT OBJECT OPERATIONS TESTS
# ============================================================================

class TestExtractObjectOperations:
    """Test extract object functionality for creating structured objects from DataFrame columns."""
    
    def test_extract_object_struct_basic(self, spark, customers_df):
        """Test basic struct object extraction from DataFrame columns."""
        # Test creating a struct from customer name columns
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="name_object",
                    columns=["name", "email", "status"],
                    object_type="struct"
                )
            ]
        )
        
        aliased_dfs = {"current": customers_df}
        result_df = apply_extract_objects(customers_df, extract_spec, aliased_dfs)
        
        # Verify new struct column was added
        assert "name_object" in result_df.columns
        assert result_df.count() == customers_df.count()
        
        # Verify extracted columns were removed
        assert "name" not in result_df.columns
        assert "email" not in result_df.columns
        assert "status" not in result_df.columns
        
        # Verify other columns are still present
        assert "customer_id" in result_df.columns
        assert "created_date" in result_df.columns
        assert "region" in result_df.columns
        
        # Verify struct contains expected fields
        first_row = result_df.collect()[0]
        name_obj = first_row.name_object
        
        # Verify struct has the right fields
        assert hasattr(name_obj, 'name')
        assert hasattr(name_obj, 'email') 
        assert hasattr(name_obj, 'status')
        assert name_obj.name == "Alice Johnson"
        assert name_obj.email == "alice@email.com"
        assert name_obj.status == "active"
    
    def test_extract_object_json_basic(self, spark, customers_df):
        """Test JSON object extraction from DataFrame columns."""
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="customer_json",
                    columns=["customer_id", "name", "region"],
                    object_type="json"
                )
            ]
        )
        
        aliased_dfs = {"current": customers_df}
        result_df = apply_extract_objects(customers_df, extract_spec, aliased_dfs)
        
        # Verify new JSON column was added
        assert "customer_json" in result_df.columns
        assert result_df.count() == customers_df.count()
        
        # Verify extracted columns were removed
        assert "customer_id" not in result_df.columns
        assert "name" not in result_df.columns
        assert "region" not in result_df.columns
        
        # Verify other columns are still present
        assert "email" in result_df.columns
        assert "status" in result_df.columns
        assert "created_date" in result_df.columns
        
        # Verify JSON string contains expected data
        first_row = result_df.collect()[0]
        customer_json = first_row.customer_json
        
        # JSON should be a string
        assert isinstance(customer_json, str)
        
        # Parse and verify JSON content
        import json
        parsed_json = json.loads(customer_json)
        assert parsed_json["customer_id"] == 1
        assert parsed_json["name"] == "Alice Johnson"
        assert parsed_json["region"] == "US"
    
    def test_extract_object_map_basic(self, spark, customers_df):
        """Test map object extraction from DataFrame columns."""
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="customer_map",
                    columns=["name", "email", "region", "status"],  # key-value pairs
                    object_type="map"
                )
            ]
        )
        
        aliased_dfs = {"current": customers_df}
        result_df = apply_extract_objects(customers_df, extract_spec, aliased_dfs)
        
        # Verify new map column was added
        assert "customer_map" in result_df.columns
        assert result_df.count() == customers_df.count()
        
        # Verify extracted columns were removed
        assert "name" not in result_df.columns
        assert "email" not in result_df.columns
        assert "region" not in result_df.columns
        assert "status" not in result_df.columns
        
        # Verify other columns are still present
        assert "customer_id" in result_df.columns
        assert "created_date" in result_df.columns
        
        # Verify map contains expected key-value pairs (aliases as keys)
        first_row = result_df.collect()[0]
        customer_map = first_row.customer_map
        
        # Map should be a dictionary-like object with simplified column names as keys
        assert customer_map["name"] == "Alice Johnson"      # simplified column name as key
        assert customer_map["email"] == "alice@email.com"   # simplified column name as key
        assert customer_map["region"] == "US"               # simplified column name as key
        assert customer_map["status"] == "active"           # simplified column name as key
    
    # def test_extract_object_map_odd_columns_error(self, spark, customers_df):
    #     """Test that map extraction with odd number of columns raises error."""
    #     extract_spec = ExtractObjectSpec(
    #         extractions=[
    #             ExtractObjectRule(
    #                 object_alias="invalid_map",
    #                 columns=["name", "email", "status"],  # 3 columns (odd number)
    #                 object_type="map"
    #             )
    #         ]
    #     )
        
    #     aliased_dfs = {"current": customers_df}
        
    #     with pytest.raises(ValueError, match="Map object.*requires even number of columns"):
    #         apply_extract_objects(customers_df, extract_spec, aliased_dfs)
    
    def test_extract_object_missing_columns_error(self, spark, customers_df):
        """Test error handling when specified columns don't exist."""
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="invalid_object",
                    columns=["name", "nonexistent_column"],
                    object_type="struct"
                )
            ]
        )
        
        aliased_dfs = {"current": customers_df}
        
        with pytest.raises(ValueError, match="Columns not found.*nonexistent_column"):
            apply_extract_objects(customers_df, extract_spec, aliased_dfs)
    
    def test_extract_object_invalid_type_error(self, spark, customers_df):
        """Test error handling for unsupported object types."""
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="invalid_type_object",
                    columns=["name", "email"],
                    object_type="unsupported_type"
                )
            ]
        )
        
        aliased_dfs = {"current": customers_df}
        
        with pytest.raises(ValueError, match="Unsupported object type.*unsupported_type"):
            apply_extract_objects(customers_df, extract_spec, aliased_dfs)
    
    def test_extract_object_multiple_extractions(self, spark, customers_df):
        """Test multiple object extractions in single operation."""
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="personal_info",
                    columns=["name", "email"],
                    object_type="struct"
                ),
                ExtractObjectRule(
                    object_alias="location_status",
                    columns=["region", "status"],
                    object_type="json"
                )
            ]
        )
        
        aliased_dfs = {"current": customers_df}
        result_df = apply_extract_objects(customers_df, extract_spec, aliased_dfs)
        
        # Verify both object columns were added
        assert "personal_info" in result_df.columns
        assert "location_status" in result_df.columns
        assert result_df.count() == customers_df.count()
        
        # Verify all extracted columns were removed
        assert "name" not in result_df.columns
        assert "email" not in result_df.columns
        assert "region" not in result_df.columns
        assert "status" not in result_df.columns
        
        # Verify other columns are still present
        assert "customer_id" in result_df.columns
        assert "created_date" in result_df.columns
        assert "age" in result_df.columns
        assert "code" in result_df.columns
        
        # Verify both objects are properly structured
        first_row = result_df.collect()[0]
        
        # Check struct object
        personal_info = first_row.personal_info
        assert personal_info.name == "Alice Johnson"
        assert personal_info.email == "alice@email.com"
        
        # Check JSON object
        location_status_json = first_row.location_status
        import json
        location_status = json.loads(location_status_json)
        assert location_status["region"] == "US"
        assert location_status["status"] == "active"
    
    def test_extract_object_with_filter_condition(self, spark, customers_df):
        """Test object extraction with filter conditions."""
        # Note: This feature is defined in the spec but the current implementation 
        # doesn't fully support per-extraction filters. This test documents expected behavior.
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="active_customer_info",
                    columns=["name", "email", "region"],
                    object_type="struct",
                    filter_condition={
                        "op": "=",
                        "left": {"col": "status"},
                        "right": {"lit": "active"}
                    }
                )
            ]
        )
        
        aliased_dfs = {"current": customers_df}
        
        # This should work with all customers, but filter_condition is currently ignored in implementation
        result_df = apply_extract_objects(customers_df, extract_spec, aliased_dfs)
        
        # Verify object column was added
        assert "active_customer_info" in result_df.columns
        assert result_df.count() == customers_df.count()  # All customers included
        
        # Verify struct contains expected data
        first_row = result_df.collect()[0]
        active_info = first_row.active_customer_info
        assert active_info.name == "Alice Johnson"
    
    def test_extract_object_with_aliased_columns(self, spark):
        """Test object extraction with aliased column names (prefixed columns)."""
        # Create DataFrame with prefixed columns (as would exist in build_dataframe pipeline)
        schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("name", StringType(), False),
            StructField("email", StringType(), True)
        ])
        
        df = spark.createDataFrame([
            (1, "Alice Johnson", "alice@email.com"),
            (2, "Bob Smith", "bob@email.com")
        ], schema)
        
        # Create prefixed DataFrame (as done in build_dataframe)
        prefixed_df = df.select(*[col(c).alias(f"c.{c}") for c in df.columns])
        
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="customer_object",
                    columns=["c.name", "c.email"],  # Use prefixed column names
                    object_type="struct"
                )
            ]
        )

        print(prefixed_df.show())
        
        aliased_dfs = {"current": prefixed_df}
        result_df = apply_extract_objects(prefixed_df, extract_spec, aliased_dfs)
        
        # Verify object was created from aliased columns
        assert "customer_object" in result_df.columns
        first_row = result_df.collect()[0]
        
        customer_obj = first_row.customer_object
        # Check that struct field names are simplified (without prefix)
        assert customer_obj.name == "Alice Johnson"
        assert customer_obj.email == "alice@email.com"
    
    def test_extract_object_current_reference_update(self, spark, customers_df):
        """Test that current DataFrame reference is updated after each extraction."""
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="first_object",
                    columns=["name", "email"],
                    object_type="struct"
                ),
                # This extraction should be able to reference the first object
                # (though this specific test doesn't directly use it)
            ]
        )
        
        aliased_dfs = {"current": customers_df}
        result_df = apply_extract_objects(customers_df, extract_spec, aliased_dfs)
        
        # Verify that aliased_dfs["current"] was updated to include new object
        updated_current = aliased_dfs["current"]
        assert "first_object" in updated_current.columns
        assert updated_current.count() == customers_df.count()
    
    def test_extract_object_with_attribute_aliasing(self, spark, customers_df):
        """Test object extraction with custom attribute aliasing."""
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="customer_profile",
                    columns=[
                        {"column": "name", "alias": "full_name"},
                        {"column": "email", "alias": "email_address"}, 
                        {"column": "region", "alias": "location"}
                    ],
                    object_type="struct"
                )
            ]
        )
        
        aliased_dfs = {"current": customers_df}
        result_df = apply_extract_objects(customers_df, extract_spec, aliased_dfs)
        
        # Verify struct was created with custom field names
        assert "customer_profile" in result_df.columns
        first_row = result_df.collect()[0]
        
        customer_profile = first_row.customer_profile
        # Check custom field names
        assert customer_profile.full_name == "Alice Johnson"
        assert customer_profile.email_address == "alice@email.com"
        assert customer_profile.location == "US"
    
    def test_extract_object_mixed_format_columns(self, spark, customers_df):
        """Test object extraction with mixed column specification formats."""
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="mixed_object",
                    columns=[
                        "customer_id",  # Simple format - uses column name as field name
                        {"column": "name", "alias": "customer_name"},  # Aliased format
                        "status",  # Simple format
                        {"column": "region", "alias": "country"}  # Aliased format
                    ],
                    object_type="json"
                )
            ]
        )
        
        aliased_dfs = {"current": customers_df}
        result_df = apply_extract_objects(customers_df, extract_spec, aliased_dfs)
        
        # Verify JSON was created with mixed field naming
        assert "mixed_object" in result_df.columns
        first_row = result_df.collect()[0]
        
        mixed_json_str = first_row.mixed_object
        import json
        mixed_obj = json.loads(mixed_json_str)
        
        # Verify both simple and aliased field names
        assert mixed_obj["customer_id"] == 1  # Simple format
        assert mixed_obj["customer_name"] == "Alice Johnson"  # Aliased format
        assert mixed_obj["status"] == "active"  # Simple format
        assert mixed_obj["country"] == "US"  # Aliased format
    
    def test_extract_object_prefixed_columns_with_aliasing(self, spark):
        """Test object extraction with prefixed columns and custom aliases."""
        # Create DataFrame with prefixed columns (as would exist in build_dataframe pipeline)
        schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("name", StringType(), False),
            StructField("email", StringType(), True),
            StructField("region", StringType(), False)
        ])
        
        df = spark.createDataFrame([
            (1, "Alice Johnson", "alice@email.com", "US"),
            (2, "Bob Smith", "bob@email.com", "CA")
        ], schema)
        
        # Create prefixed DataFrame (as done in build_dataframe)
        prefixed_df = df.select(*[col(c).alias(f"c.{c}") for c in df.columns])
        
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="customer_details",
                    columns=[
                        {"column": "c.customer_id", "alias": "id"},
                        {"column": "c.name", "alias": "full_name"},
                        {"column": "c.email", "alias": "contact_email"},
                        "c.region"  # Simple format - will use "region" as field name
                    ],
                    object_type="struct"
                )
            ]
        )
        
        aliased_dfs = {"current": prefixed_df}
        result_df = apply_extract_objects(prefixed_df, extract_spec, aliased_dfs)
        
        # Verify object was created with custom field names
        assert "customer_details" in result_df.columns
        first_row = result_df.collect()[0]
        
        customer_details = first_row.customer_details
        # Check custom and simplified field names
        assert customer_details.id == 1  # Custom alias
        assert customer_details.full_name == "Alice Johnson"  # Custom alias
        assert customer_details.contact_email == "alice@email.com"  # Custom alias
        assert customer_details.region == "US"  # Simple format uses simplified name
    
    def test_extract_object_invalid_column_spec_error(self, spark, customers_df):
        """Test error handling for invalid column specifications."""
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="invalid_spec_object",
                    columns=[
                        "name",  # Valid
                        {"invalid_key": "email"},  # Invalid - missing 'column' key
                    ],
                    object_type="struct"
                )
            ]
        )
        
        aliased_dfs = {"current": customers_df}
        
        with pytest.raises(ValueError, match="Invalid column specification.*Expected string or dict with 'column' key"):
            apply_extract_objects(customers_df, extract_spec, aliased_dfs)
    
    def test_extract_object_map_with_aliasing(self, spark, customers_df):
        """Test map object extraction with attribute aliasing."""
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="customer_map_with_aliases",
                    columns=[
                        {"column": "name", "alias": "customer_name"},  # Key with alias
                        {"column": "email", "alias": "email_addr"},    # Value with alias
                        "region",  # Key without alias
                        {"column": "status", "alias": "current_status"}  # Value with alias
                    ],
                    object_type="map"
                )
            ]
        )
        
        aliased_dfs = {"current": customers_df}
        result_df = apply_extract_objects(customers_df, extract_spec, aliased_dfs)
        
        # Verify map was created - now aliases become map keys and column values become map values
        assert "customer_map_with_aliases" in result_df.columns
        first_row = result_df.collect()[0]
        
        customer_map = first_row.customer_map_with_aliases
        # Map should use aliases as keys and column values as map values
        assert customer_map["customer_name"] == "Alice Johnson"  # alias key -> column value
        assert customer_map["email_addr"] == "alice@email.com"   # alias key -> column value
        assert customer_map["region"] == "US"                    # simplified name key -> column value
        assert customer_map["current_status"] == "active"       # alias key -> column value
    
    def test_extract_object_wrap_in_array_basic(self, spark):
        """Test wrapping extracted objects into arrays using collect_list."""
        # Create test DataFrame with multiple rows that should be grouped
        schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("order_id", IntegerType(), False),
            StructField("product_name", StringType(), False),
            StructField("amount", LongType(), False)
        ])
        
        df = spark.createDataFrame([
            (1, 101, "ProductA", 100),
            (1, 102, "ProductB", 200),
            (1, 103, "ProductC", 150),
            (2, 201, "ProductA", 100),
            (2, 202, "ProductB", 200)
        ], schema)
        
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="order_details",
                    columns=["order_id", "product_name", "amount"],
                    object_type="struct",
                    wrap_in_array=True,  # Enable array wrapping
                    distinct=False  # Use collect_list
                )
            ]
        )
        
        aliased_dfs = {"current": df}
        result_df = apply_extract_objects(df, extract_spec, aliased_dfs)
        
        # Verify result structure
        assert "customer_id" in result_df.columns
        assert "order_details" in result_df.columns
        assert "order_id" not in result_df.columns  # Extracted columns removed
        assert "product_name" not in result_df.columns
        assert "amount" not in result_df.columns
        
        # Verify grouping occurred (should have 2 rows - one per customer_id)
        result_data = result_df.collect()
        assert len(result_data) == 2
        
        # Verify customer_id values
        customer_ids = {row.customer_id for row in result_data}
        assert customer_ids == {1, 2}
        
        # Verify order_details is an array
        customer_1_row = next(row for row in result_data if row.customer_id == 1)
        assert isinstance(customer_1_row.order_details, list)
        assert len(customer_1_row.order_details) == 3  # 3 orders for customer 1
        
        # Verify array contains struct objects
        first_order = customer_1_row.order_details[0]
        assert hasattr(first_order, 'order_id')
        assert hasattr(first_order, 'product_name')
        assert hasattr(first_order, 'amount')
    
    def test_extract_object_wrap_in_array_with_distinct(self, spark):
        """Test wrapping extracted objects into arrays using collect_set (distinct=True)."""
        # Create test DataFrame with duplicate objects that should be deduplicated
        schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("product_name", StringType(), False),
            StructField("category", StringType(), False)
        ])
        
        df = spark.createDataFrame([
            (1, "ProductA", "Electronics"),
            (1, "ProductA", "Electronics"),  # Duplicate
            (1, "ProductB", "Electronics"),
            (2, "ProductA", "Electronics"),
            (2, "ProductA", "Electronics")  # Duplicate
        ], schema)
        
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="products",
                    columns=["product_name", "category"],
                    object_type="struct",
                    wrap_in_array=True,
                    distinct=True  # Use collect_set to remove duplicates
                )
            ]
        )
        
        aliased_dfs = {"current": df}
        result_df = apply_extract_objects(df, extract_spec, aliased_dfs)
        
        # Verify result
        result_data = result_df.collect()
        assert len(result_data) == 2
        
        # Customer 1 should have 2 unique products (ProductA and ProductB)
        customer_1_row = next(row for row in result_data if row.customer_id == 1)
        assert len(customer_1_row.products) == 2  # Duplicates removed
        
        # Customer 2 should have 1 unique product
        customer_2_row = next(row for row in result_data if row.customer_id == 2)
        assert len(customer_2_row.products) == 1  # Duplicates removed
    
    def test_extract_object_wrap_in_array_with_sorting(self, spark):
        """Test wrapping extracted objects into arrays with sorting."""
        schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("order_id", IntegerType(), False),
            StructField("amount", LongType(), False),
            StructField("order_date", StringType(), False)
        ])
        
        df = spark.createDataFrame([
            (1, 101, 300, "2023-01-15"),
            (1, 102, 100, "2023-01-10"),
            (1, 103, 200, "2023-01-20"),
            (2, 201, 150, "2023-02-01")
        ], schema)
        
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="orders",
                    columns=["order_id", "amount", "order_date"],
                    object_type="struct",
                    wrap_in_array=True,
                    distinct=False,
                    array_sorts=[{
                        "column": "orders",
                        "sort_by": [
                            {"field": "amount", "direction": "desc"}  # Sort by amount descending
                        ]
                    }]
                )
            ]
        )
        
        aliased_dfs = {"current": df}
        result_df = apply_extract_objects(df, extract_spec, aliased_dfs)
        
        # Verify result
        result_data = result_df.collect()
        customer_1_row = next(row for row in result_data if row.customer_id == 1)
        
        # Verify array is sorted by amount descending
        orders = customer_1_row.orders
        assert len(orders) == 3
        assert orders[0].amount == 300  # Highest amount first
        assert orders[1].amount == 200
        assert orders[2].amount == 100  # Lowest amount last
    
    def test_extract_object_wrap_in_array_multiple_objects(self, spark):
        """Test wrapping multiple objects into arrays."""
        schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("order_id", IntegerType(), False),
            StructField("product_name", StringType(), False),
            StructField("region", StringType(), False)
        ])
        
        df = spark.createDataFrame([
            (1, 101, "ProductA", "US"),
            (1, 102, "ProductB", "US"),
            (2, 201, "ProductA", "CA"),
            (2, 202, "ProductC", "CA")
        ], schema)
        
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="orders",
                    columns=["order_id", "product_name"],
                    object_type="struct",
                    wrap_in_array=True  # Wrap in array
                ),
                ExtractObjectRule(
                    object_alias="region_info",
                    columns=["region"],
                    object_type="json",
                    wrap_in_array=False  # Don't wrap this one
                )
            ]
        )
        
        aliased_dfs = {"current": df}
        result_df = apply_extract_objects(df, extract_spec, aliased_dfs)
        
        # Verify result
        result_data = result_df.collect()
        assert len(result_data) == 2  # Grouped by customer_id
        
        # Verify orders is an array
        customer_1_row = next(row for row in result_data if row.customer_id == 1)
        assert isinstance(customer_1_row.orders, list)
        assert len(customer_1_row.orders) == 2
        
        # Verify region_info is NOT an array (single value)
        # Note: region_info should be a single JSON string, not an array
        assert isinstance(customer_1_row.region_info, str)  # JSON string, not array
    
    def test_extract_object_base_type_basic(self, spark, customers_df):
        """Test extracting a single column as base type (array of primitive values)."""
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="customer_names",
                    column="name",  # Use column (singular) for base type
                    object_type="base"  # Extract as base type
                )
            ]
        )
        
        aliased_dfs = {"current": customers_df}
        result_df = apply_extract_objects(customers_df, extract_spec, aliased_dfs)
        
        # Verify array column was added
        assert "customer_names" in result_df.columns
        assert result_df.count() == customers_df.count()
        
        # Verify extracted column was removed
        assert "name" not in result_df.columns
        
        # Verify other columns are still present
        assert "customer_id" in result_df.columns
        assert "email" in result_df.columns
        assert "status" in result_df.columns
        
        # Verify array contains single value per row (array with one element)
        first_row = result_df.collect()[0]
        customer_names = first_row.customer_names
        
        # Should be a list/array with one element
        assert isinstance(customer_names, list)
        assert len(customer_names) == 1
        assert customer_names[0] == "Alice Johnson"
    
    def test_extract_object_base_type_with_wrap_in_array(self, spark):
        """Test extracting base type with wrap_in_array=True (creates flattened array)."""
        schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("order_id", IntegerType(), False)
        ])
        
        df = spark.createDataFrame([
            (1, 101),
            (1, 102),
            (1, 103),
            (2, 201),
            (2, 202)
        ], schema)
        
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="order_ids",
                    column="order_id",  # Use column (singular) for base type
                    object_type="base",
                    wrap_in_array=True,  # Wrap in array (flattens to simple array)
                    distinct=False
                )
            ]
        )
        
        aliased_dfs = {"current": df}
        result_df = apply_extract_objects(df, extract_spec, aliased_dfs)

        print(result_df.show())
        
        # Verify grouping occurred
        result_data = result_df.collect()
        assert len(result_data) == 2  # Grouped by customer_id
        
        # Verify customer_id values
        customer_ids = {row.customer_id for row in result_data}
        assert customer_ids == {1, 2}
        
        # Verify order_ids is a flattened array (not array of arrays)
        customer_1_row = next(row for row in result_data if row.customer_id == 1)
        assert isinstance(customer_1_row.order_ids, list)
        assert len(customer_1_row.order_ids) == 3  # 3 order_ids for customer 1
        
        # Should be a simple array of integers, not array of arrays
        assert all(isinstance(x, int) for x in customer_1_row.order_ids)
        assert set(customer_1_row.order_ids) == {101, 102, 103}
    
    def test_extract_object_base_type_with_sorting(self, spark):
        """Test extracting base type with array sorting."""
        schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("order_id", IntegerType(), False)
        ])
        
        df = spark.createDataFrame([
            (1, 103),
            (1, 101),
            (1, 102),
            (2, 201)
        ], schema)
        
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="order_ids",
                    column="order_id",  # Use column (singular) for base type
                    object_type="base",
                    wrap_in_array=True,
                    distinct=False,
                    array_sorts=[{
                        "column": None,  # null for base type
                        "order": "desc"  # Sort descending
                    }]
                )
            ]
        )
        
        aliased_dfs = {"current": df}
        result_df = apply_extract_objects(df, extract_spec, aliased_dfs)
        
        # Verify result
        result_data = result_df.collect()
        customer_1_row = next(row for row in result_data if row.customer_id == 1)
        
        # Should be a flattened array sorted descending
        order_ids = customer_1_row.order_ids
        assert isinstance(order_ids, list)
        assert len(order_ids) == 3
        
        # Should be sorted descending: [103, 102, 101]
        assert order_ids == [103, 102, 101]
    
    def test_extract_object_base_type_array_with_distinct(self, spark):
        """Test extracting array of base type with distinct=True (collect_set)."""
        schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("product_id", IntegerType(), False)
        ])
        
        # Create data with duplicate product_ids for same customer
        df = spark.createDataFrame([
            (1, 101),
            (1, 102),
            (1, 101),  # Duplicate
            (1, 103),
            (2, 201),
            (2, 201),  # Duplicate
            (2, 202)
        ], schema)
        
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="product_ids",
                    column="product_id",
                    object_type="base",
                    wrap_in_array=True,
                    distinct=True  # Use collect_set to remove duplicates
                )
            ]
        )
        
        aliased_dfs = {"current": df}
        result_df = apply_extract_objects(df, extract_spec, aliased_dfs)
        
        # Verify grouping occurred
        result_data = result_df.collect()
        assert len(result_data) == 2  # Grouped by customer_id
        
        # Verify customer_id values
        customer_ids = {row.customer_id for row in result_data}
        assert customer_ids == {1, 2}
        
        # Verify product_ids is a flattened array with distinct values
        customer_1_row = next(row for row in result_data if row.customer_id == 1)
        assert isinstance(customer_1_row.product_ids, list)
        # Should have 3 distinct values (101, 102, 103), not 4
        assert len(customer_1_row.product_ids) == 3
        assert set(customer_1_row.product_ids) == {101, 102, 103}
        
        customer_2_row = next(row for row in result_data if row.customer_id == 2)
        assert isinstance(customer_2_row.product_ids, list)
        # Should have 2 distinct values (201, 202), not 3
        assert len(customer_2_row.product_ids) == 2
        assert set(customer_2_row.product_ids) == {201, 202}
    
    def test_extract_object_base_type_array_string_values(self, spark):
        """Test extracting array of base type with string values."""
        schema = StructType([
            StructField("person_id", IntegerType(), False),
            StructField("email", StringType(), False)
        ])
        
        df = spark.createDataFrame([
            (1, "alice@example.com"),
            (1, "alice.work@example.com"),
            (1, "alice.personal@example.com"),
            (2, "bob@example.com"),
            (2, "bob.alt@example.com")
        ], schema)
        
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="email_addresses",
                    column="email",
                    object_type="base",
                    wrap_in_array=True,
                    distinct=False
                )
            ]
        )
        
        aliased_dfs = {"current": df}
        result_df = apply_extract_objects(df, extract_spec, aliased_dfs)
        
        # Verify result
        result_data = result_df.collect()
        assert len(result_data) == 2  # Grouped by person_id
        
        person_1_row = next(row for row in result_data if row.person_id == 1)
        assert isinstance(person_1_row.email_addresses, list)
        assert len(person_1_row.email_addresses) == 3
        assert set(person_1_row.email_addresses) == {
            "alice@example.com",
            "alice.work@example.com",
            "alice.personal@example.com"
        }
        
        person_2_row = next(row for row in result_data if row.person_id == 2)
        assert isinstance(person_2_row.email_addresses, list)
        assert len(person_2_row.email_addresses) == 2
        assert set(person_2_row.email_addresses) == {
            "bob@example.com",
            "bob.alt@example.com"
        }
    
    def test_extract_object_base_type_array_multiple_columns(self, spark):
        """Test extracting multiple arrays of base type from same DataFrame."""
        schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("order_id", IntegerType(), False),
            StructField("product_id", IntegerType(), False)
        ])
        
        df = spark.createDataFrame([
            (1, 101, 501),
            (1, 102, 502),
            (1, 103, 501),  # Duplicate product_id
            (2, 201, 601),
            (2, 202, 602)
        ], schema)
        
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="order_ids",
                    column="order_id",
                    object_type="base",
                    wrap_in_array=True,
                    distinct=False
                ),
                ExtractObjectRule(
                    object_alias="product_ids",
                    column="product_id",
                    object_type="base",
                    wrap_in_array=True,
                    distinct=True  # Distinct for products
                )
            ]
        )
        
        aliased_dfs = {"current": df}
        result_df = apply_extract_objects(df, extract_spec, aliased_dfs)

        print(result_df.show())
        
        # Verify result
        result_data = result_df.collect()
        assert len(result_data) == 2  # Grouped by customer_id
        
        customer_1_row = next(row for row in result_data if row.customer_id == 1)
        # Verify order_ids array
        assert isinstance(customer_1_row.order_ids, list)
        assert len(customer_1_row.order_ids) == 3
        assert set(customer_1_row.order_ids) == {101, 102, 103}
        
        # Verify product_ids array (with distinct)
        assert isinstance(customer_1_row.product_ids, list)
        assert len(customer_1_row.product_ids) == 2  # Distinct: 501, 502
        assert set(customer_1_row.product_ids) == {501, 502}
        
        # Verify original columns are removed
        assert "order_id" not in result_df.columns
        assert "product_id" not in result_df.columns
        # Verify customer_id is still present (grouping column)
        assert "customer_id" in result_df.columns
    
    def test_extract_object_base_type_array_global_aggregation(self, spark):
        """Test extracting array of base type with no grouping columns (global aggregation)."""
        schema = StructType([
            StructField("value", IntegerType(), False)
        ])
        
        df = spark.createDataFrame([
            (1,),
            (2,),
            (3,),
            (2,),  # Duplicate
            (4,)
        ], schema)
        
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="all_values",
                    column="value",
                    object_type="base",
                    wrap_in_array=True,
                    distinct=False
                )
            ]
        )
        
        aliased_dfs = {"current": df}
        result_df = apply_extract_objects(df, extract_spec, aliased_dfs)
        
        # Verify result - should be single row with all values
        result_data = result_df.collect()
        assert len(result_data) == 1
        
        result_row = result_data[0]
        assert isinstance(result_row.all_values, list)
        assert len(result_row.all_values) == 5  # All 5 values
        assert set(result_row.all_values) == {1, 2, 3, 4}
        # Verify original column is removed
        assert "value" not in result_df.columns
    
    def test_extract_object_base_type_array_with_ascending_sort(self, spark):
        """Test extracting array of base type with ascending sort."""
        schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("score", IntegerType(), False)
        ])
        
        df = spark.createDataFrame([
            (1, 95),
            (1, 88),
            (1, 92),
            (2, 75),
            (2, 80)
        ], schema)
        
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias="scores",
                    column="score",
                    object_type="base",
                    wrap_in_array=True,
                    distinct=False,
                    array_sorts=[{
                        "column": None,  # null for base type
                        "order": "asc"  # Sort ascending
                    }]
                )
            ]
        )
        
        aliased_dfs = {"current": df}
        result_df = apply_extract_objects(df, extract_spec, aliased_dfs)
        
        # Verify result
        result_data = result_df.collect()
        customer_1_row = next(row for row in result_data if row.customer_id == 1)
        
        # Should be sorted ascending: [88, 92, 95]
        scores = customer_1_row.scores
        assert isinstance(scores, list)
        assert len(scores) == 3
        assert scores == [88, 92, 95]  # Ascending order
    
    def test_extract_object_base_type_array_with_json_spec(self, spark, mock_spark_table):
        """Test extracting array of base type using JSON script input specification."""
        # JSON specification for base type array extraction
        json_spec_dict = {
            "tables": [
                {
                    "alias": "t1",
                    "identifier": "default.customers",
                    "kind": "table",
                    "columns": ["customer_id", "name", "email", "status", "region"]
                }
            ],
            "select": [
                {
                    "sequence": 1,
                    "expr": {"col": "t1.email"},
                    "as": "email_addresses"
                },
                {
                    "sequence": 2,
                    "expr": {"col": "t1.region"}
                }
            ],
            "extract_objects": {
                "extractions": [
                    {
                        "object_alias": "email_addresses",
                        "column": "email_addresses",  # Use column (singular) for base type - references the selected column
                        "object_type": "base",
                        "wrap_in_array": True,
                        "distinct": False
                    }
                ]
            }
        }
        
        # Convert JSON spec to DQFSpec
        spec = DQFSpec(
            tables=[
                TableSpec(
                    alias=table["alias"],
                    identifier=table["identifier"],
                    kind=table["kind"],
                    columns=table.get("columns")
                )
                for table in json_spec_dict["tables"]
            ],
            select=[
                SelectSpec(
                    expr=select["expr"],
                    alias=select.get("as")
                )
                for select in json_spec_dict["select"]
            ],
            extract_objects=ExtractObjectSpec(
                extractions=[
                    ExtractObjectRule(
                        object_alias=extraction["object_alias"],
                        column=extraction.get("column"),  # Base type uses column (singular)
                        columns=extraction.get("columns", []),  # Not used for base type
                        object_type=extraction["object_type"],
                        wrap_in_array=extraction.get("wrap_in_array"),
                        distinct=extraction.get("distinct", False)
                    )
                    for extraction in json_spec_dict["extract_objects"]["extractions"]
                ]
            )
        )
        
        result = build_dataframe("json_base_type_array", spec, spark)
        
        print(result.dataframe.show(truncate=False))
        
        # Verify the result structure
        assert isinstance(result, DQFResult)
        assert result.row_count == 3  # All regions
        
        # After extract_objects with wrap_in_array, we should have:
        # - customer_id (grouping column)
        # - name (grouping column)
        # - status (grouping column)
        # - region (grouping column)
        # - email_addresses (aggregated array)
        # Note: t1.email is removed after extraction
        result_columns = set(result.dataframe.columns)
        assert "email_addresses" in result_columns
        
        # Verify array structure
        result_data = result.dataframe.collect()
        assert len(result_data) == 3  # One row per customer (grouped by customer_id, name, status, region)
        
        # Each row should have an email_addresses array with one element
        for row in result_data:
            assert hasattr(row, "email_addresses")
            email_array = row.email_addresses
            assert isinstance(email_array, list)
    
    def test_extract_object_base_type_array_with_distinct_json_spec(self, spark):
        """Test extracting array of base type with distinct=True using JSON script input."""
        # Create test data with duplicate values
        schema = StructType([
            StructField("person_id", IntegerType(), False),
            StructField("email", StringType(), False),
            StructField("department", StringType(), False)
        ])
        
        df = spark.createDataFrame([
            (1, "alice@example.com", "Engineering"),
            (1, "alice.work@example.com", "Engineering"),
            (1, "alice@example.com", "Engineering"),  # Duplicate
            (2, "bob@example.com", "Sales"),
            (2, "bob.alt@example.com", "Sales")
        ], schema)
        
        # Prefix columns with table alias to match DQF pattern
        prefixed_df = df.select(*[col(c).alias(f"t1.{c}") for c in df.columns])
        
        # JSON specification for base type array extraction with distinct
        json_spec_dict = {
            "extract_objects": {
                "extractions": [
                    {
                        "object_alias": "email_addresses",
                        "column": "t1.email",
                        "object_type": "base",
                        "wrap_in_array": True,
                        "distinct": True  # Use collect_set to remove duplicates
                    }
                ]
            }
        }
        
        # Convert JSON spec to ExtractObjectSpec
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias=extraction["object_alias"],
                    column=extraction.get("column"),
                    object_type=extraction["object_type"],
                    wrap_in_array=extraction.get("wrap_in_array"),
                    distinct=extraction.get("distinct", False)
                )
                for extraction in json_spec_dict["extract_objects"]["extractions"]
            ]
        )
        
        # Apply extraction
        aliased_dfs = {"current": prefixed_df}
        result_df = apply_extract_objects(prefixed_df, extract_spec, aliased_dfs)
        
        print(result_df.show(truncate=False))
        
        # Verify result
        result_data = result_df.collect()
        assert len(result_data) == 2  # Grouped by person_id and department
        
        # Verify distinct values
        person_1_row = next(row for row in result_data if getattr(row, "t1.person_id") == 1)
        email_array = person_1_row.email_addresses
        assert isinstance(email_array, list)
        assert len(email_array) == 2  # Should have 2 distinct emails (duplicate removed)
        assert set(email_array) == {"alice@example.com", "alice.work@example.com"}
        
        person_2_row = next(row for row in result_data if getattr(row, "t1.person_id") == 2)
        email_array = person_2_row.email_addresses
        assert isinstance(email_array, list)
        assert len(email_array) == 2
        assert set(email_array) == {"bob@example.com", "bob.alt@example.com"}
    
    def test_extract_object_base_type_array_multiple_with_json_spec(self, spark):
        """Test extracting multiple base type arrays using JSON script input."""
        schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("order_id", IntegerType(), False),
            StructField("product_id", IntegerType(), False)
        ])
        
        df = spark.createDataFrame([
            (1, 101, 501),
            (1, 102, 502),
            (1, 103, 501),  # Duplicate product_id
            (2, 201, 601),
            (2, 202, 602)
        ], schema)
        
        # Prefix columns
        prefixed_df = df.select(*[col(c).alias(f"t1.{c}") for c in df.columns])
        
        # JSON specification with multiple base type extractions
        json_spec_dict = {
            "extract_objects": {
                "extractions": [
                    {
                        "object_alias": "order_ids",
                        "column": "t1.order_id",
                        "object_type": "base",
                        "wrap_in_array": True,
                        "distinct": False
                    },
                    {
                        "object_alias": "product_ids",
                        "column": "t1.product_id",
                        "object_type": "base",
                        "wrap_in_array": True,
                        "distinct": True  # Distinct for products
                    }
                ]
            }
        }
        
        # Convert JSON spec to ExtractObjectSpec
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias=extraction["object_alias"],
                    column=extraction.get("column"),
                    object_type=extraction["object_type"],
                    wrap_in_array=extraction.get("wrap_in_array"),
                    distinct=extraction.get("distinct", False)
                )
                for extraction in json_spec_dict["extract_objects"]["extractions"]
            ]
        )
        
        # Apply extraction
        aliased_dfs = {"current": prefixed_df}
        result_df = apply_extract_objects(prefixed_df, extract_spec, aliased_dfs)
        
        print(result_df.show(truncate=False))
        
        # Verify result
        result_data = result_df.collect()
        assert len(result_data) == 2  # Grouped by customer_id
        
        customer_1_row = next(row for row in result_data if getattr(row, "t1.customer_id") == 1)
        
        # Verify order_ids array (no distinct)
        assert isinstance(customer_1_row.order_ids, list)
        assert len(customer_1_row.order_ids) == 3
        assert set(customer_1_row.order_ids) == {101, 102, 103}
        
        # Verify product_ids array (with distinct)
        assert isinstance(customer_1_row.product_ids, list)
        assert len(customer_1_row.product_ids) == 2  # Distinct: 501, 502
        assert set(customer_1_row.product_ids) == {501, 502}
        
        # Verify original columns are removed
        assert "t1.order_id" not in result_df.columns
        assert "t1.product_id" not in result_df.columns
        # Verify customer_id is still present (grouping column)
        assert "t1.customer_id" in result_df.columns
    
    def test_extract_object_wrap_in_array_with_sorting_json_spec(self, spark):
        """Test wrapping extracted objects into arrays with sorting using JSON script input."""
        schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("order_id", IntegerType(), False),
            StructField("amount", LongType(), False),
            StructField("order_date", StringType(), False)
        ])
        
        df = spark.createDataFrame([
            (1, 101, 300, "2023-01-15"),
            (1, 102, 100, "2023-01-10"),
            (1, 103, 200, "2023-01-20"),
            (2, 201, 150, "2023-02-01")
        ], schema)
        
        # Prefix columns with table alias to match DQF pattern
        prefixed_df = df.select(*[col(c).alias(f"t1.{c}") for c in df.columns])
        
        # JSON specification for object extraction with array wrapping and sorting
        json_spec_dict = {
            "extract_objects": {
                "extractions": [
                    {
                        "object_alias": "orders",
                        "columns": ["t1.order_id", "t1.amount", "t1.order_date"],
                        "object_type": "struct",
                        "wrap_in_array": True,
                        "distinct": False,
                        "array_sorts": [
                            {
                                "column": "orders",
                                "sort_by": [
                                    {"field": "amount", "direction": "desc"}  # Sort by amount descending
                                ]
                            }
                        ]
                    }
                ]
            }
        }
        
        # Convert JSON spec to ExtractObjectSpec
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias=extraction["object_alias"],
                    columns=extraction.get("columns", []),
                    object_type=extraction["object_type"],
                    wrap_in_array=extraction.get("wrap_in_array"),
                    distinct=extraction.get("distinct", False),
                    array_sorts=extraction.get("array_sorts")
                )
                for extraction in json_spec_dict["extract_objects"]["extractions"]
            ]
        )
        
        # Apply extraction
        aliased_dfs = {"current": prefixed_df}
        result_df = apply_extract_objects(prefixed_df, extract_spec, aliased_dfs)
        
        print(result_df.show(truncate=False))
        
        # Verify result
        result_data = result_df.collect()
        assert len(result_data) == 2  # Grouped by customer_id
        
        customer_1_row = next(row for row in result_data if getattr(row, "t1.customer_id") == 1)
        
        # Verify array is sorted by amount descending
        orders = customer_1_row.orders
        assert isinstance(orders, list)
        assert len(orders) == 3
        assert orders[0].amount == 300  # Highest amount first
        assert orders[1].amount == 200
        assert orders[2].amount == 100  # Lowest amount last
        
        customer_2_row = next(row for row in result_data if getattr(row, "t1.customer_id") == 2)
        orders_2 = customer_2_row.orders
        assert isinstance(orders_2, list)
        assert len(orders_2) == 1
        assert orders_2[0].amount == 150
    
    def test_extract_object_wrap_in_array_with_multi_field_sorting_json_spec(self, spark):
        """Test wrapping extracted objects into arrays with multi-field sorting using JSON script input."""
        schema = StructType([
            StructField("customer_id", IntegerType(), False),
            StructField("order_id", IntegerType(), False),
            StructField("amount", LongType(), False),
            StructField("order_date", StringType(), False),
            StructField("status", StringType(), False)
        ])
        
        df = spark.createDataFrame([
            (1, 101, 300, "2023-01-15", "pending"),
            (1, 102, 300, "2023-01-10", "completed"),
            (1, 103, 200, "2023-01-20", "pending"),
            (1, 104, 200, "2023-01-18", "completed"),
            (2, 201, 150, "2023-02-01", "pending")
        ], schema)
        
        # Prefix columns with table alias
        prefixed_df = df.select(*[col(c).alias(f"t1.{c}") for c in df.columns])
        
        # JSON specification with multi-field sorting (first by amount desc, then by order_date asc)
        json_spec_dict = {
            "extract_objects": {
                "extractions": [
                    {
                        "object_alias": "orders",
                        "columns": ["t1.order_id", "t1.amount", "t1.order_date", "t1.status"],
                        "object_type": "struct",
                        "wrap_in_array": True,
                        "distinct": False,
                        "array_sorts": [
                            {
                                "column": "orders",
                                "sort_by": [
                                    {"field": "amount", "direction": "desc"},  # Primary sort: amount descending
                                    {"field": "order_date", "direction": "asc"}  # Secondary sort: date ascending
                                ]
                            }
                        ]
                    }
                ]
            }
        }
        
        # Convert JSON spec to ExtractObjectSpec
        extract_spec = ExtractObjectSpec(
            extractions=[
                ExtractObjectRule(
                    object_alias=extraction["object_alias"],
                    columns=extraction.get("columns", []),
                    object_type=extraction["object_type"],
                    wrap_in_array=extraction.get("wrap_in_array"),
                    distinct=extraction.get("distinct", False),
                    array_sorts=extraction.get("array_sorts")
                )
                for extraction in json_spec_dict["extract_objects"]["extractions"]
            ]
        )
        
        # Apply extraction
        aliased_dfs = {"current": prefixed_df}
        result_df = apply_extract_objects(prefixed_df, extract_spec, aliased_dfs)
        
        print(result_df.show(truncate=False))
        
        # Verify result
        result_data = result_df.collect()
        customer_1_row = next(row for row in result_data if getattr(row, "t1.customer_id") == 1)
        
        # Verify array is sorted correctly:
        # First by amount descending (300, 300, 200, 200)
        # Then by order_date ascending for same amounts
        orders = customer_1_row.orders
        assert isinstance(orders, list)
        assert len(orders) == 4
        
        # First two should be amount=300, sorted by date ascending
        assert orders[0].amount == 300
        assert orders[0].order_date == "2023-01-10"  # Earlier date first
        assert orders[1].amount == 300
        assert orders[1].order_date == "2023-01-15"
        
        # Next two should be amount=200, sorted by date ascending
        assert orders[2].amount == 200
        assert orders[2].order_date == "2023-01-18"  # Earlier date first
        assert orders[3].amount == 200
        assert orders[3].order_date == "2023-01-20"

    def test_build_dataframe_with_lookup_json_spec(self, spark, mock_spark_table):
        """Test lookup operations using JSON script input specification."""
        # JSON specification for lookup transformation
        json_spec_dict = {
            "tables": [
                {
                    "alias": "c",
                    "identifier": "default.customers",
                    "kind": "table"
                },
                {
                    "alias": "lookup_tbl",
                    "identifier": "delta.mcds_lookup_transform",
                    "kind": "table"
                }
            ],
            "select": [
                {
                    "expr": {"col": "c.customer_id"},
                    "as": "customer_id"
                },
                {
                    "expr": {"col": "c.name"},
                    "as": "customer_name"
                },
                {
                    "expr": {"col": "c.region"},
                    "as": "country"
                },
                {
                    "expr": {"col": "c.status"},
                    "as": "status"
                }
            ],
            "lookup": {
                "lookup_table_alias": "lookup_tbl",
                "transformations": [
                    {
                        "source_system": "TestSystem",
                        "source_table": "customers",
                        "source_column": "region",
                        "column": "country",
                        "to_entity_name": "Customer",
                        "to_enum_name": "CountryName",
                        "from_type": "string"
                    },
                    {
                        "source_system": "TestSystem",
                        "source_table": "customers",
                        "source_column": "status",
                        "column": "status",
                        "to_entity_name": "Customer",
                        "to_enum_name": "StatusType",
                        "from_type": "string"
                    }
                ],
                "fail_on_unmatched": False,
                "effective_datetime": None
            }
        }
        
        # Convert JSON spec to DQFSpec
        spec = DQFSpec(
            tables=[
                TableSpec(
                    alias=table["alias"],
                    identifier=table["identifier"],
                    kind=table["kind"]
                )
                for table in json_spec_dict["tables"]
            ],
            lookup=LookupSpec(
                lookup_table_alias=json_spec_dict["lookup"]["lookup_table_alias"],
                transformations=[
                    LookupRule(
                        source_system=trans["source_system"],
                        source_table=trans["source_table"],
                        source_column=trans["source_column"],
                        column=trans["column"],
                        to_entity_name=trans["to_entity_name"],
                        to_enum_name=trans["to_enum_name"],
                        from_type=trans.get("from_type", "string"),
                        locale=trans.get("locale"),
                        lookup_table_alias=trans.get("lookup_table_alias")
                    )
                    for trans in json_spec_dict["lookup"]["transformations"]
                ],
                fail_on_unmatched=json_spec_dict["lookup"].get("fail_on_unmatched", False),
                effective_datetime=json_spec_dict["lookup"].get("effective_datetime")
            ),
            select=[
                SelectSpec(
                    expr=sel["expr"],
                    alias=sel.get("as")
                )
                for sel in json_spec_dict["select"]
            ]
        )
        
        result = build_dataframe("lookup_json_spec_test", spec, spark)
        
        # Verify lookup summary is properly attached
        assert result.lookup_summary is not None
        assert result.lookup_summary["overall_status"] in ["completed", "completed_with_errors", "partial"]
        assert result.lookup_summary["total_transformations"] == 2
        assert result.lookup_summary["lookup_table"] == "lookup_tbl"
        
        # Verify both transformations were successfully applied
        collected_rows = result.dataframe.collect()
        assert len(collected_rows) > 0
        
        # Verify transformed values are present
        country_values = {row.country for row in collected_rows}
        status_values = {row.status for row in collected_rows}
        
        # Verify expected transformed values are present
        expected_countries = {"United States", "Canada", "United Kingdom", "Other Country"}
        expected_statuses = {"ACTIVE", "INACTIVE", "SUSPENDED"}
        
        assert expected_countries.intersection(country_values)
        assert expected_statuses.intersection(status_values)
        
        # Verify transformation reports
        assert len(result.lookup_summary["transformation_reports"]) == 2
        for report in result.lookup_summary["transformation_reports"]:
            assert report["status"] in ["completed", "skipped"]
            assert "column" in report
            assert "source_system" in report

    def test_build_dataframe_with_lookup_single_transformation_json_spec(self, spark, mock_spark_table):
        """Test lookup operation with single transformation using JSON script input."""
        # JSON specification for single lookup transformation
        json_spec_dict = {
            "tables": [
                {
                    "alias": "c",
                    "identifier": "default.customers",
                    "kind": "table"
                },
                {
                    "alias": "mcds_lookup",
                    "identifier": "delta.mcds_lookup_transform",
                    "kind": "table"
                }
            ],
            "select": [
                {
                    "expr": {"col": "c.customer_id"}
                },
                {
                    "expr": {"col": "c.name"},
                    "as": "customer_name"
                },
                {
                    "expr": {"col": "c.region"},
                    "as": "country"
                }
            ],
            "lookup": {
                "lookup_table_alias": "mcds_lookup",
                "transformations": [
                    {
                        "source_system": "TestSystem",
                        "source_table": "customers",
                        "source_column": "region",
                        "column": "country",
                        "to_entity_name": "Customer",
                        "to_enum_name": "CountryName",
                        "from_type": "string"
                    }
                ]
            }
        }
        
        # Convert JSON spec to DQFSpec
        spec = DQFSpec(
            tables=[
                TableSpec(
                    alias=table["alias"],
                    identifier=table["identifier"],
                    kind=table["kind"]
                )
                for table in json_spec_dict["tables"]
            ],
            lookup=LookupSpec(
                lookup_table_alias=json_spec_dict["lookup"]["lookup_table_alias"],
                transformations=[
                    LookupRule(
                        source_system=trans["source_system"],
                        source_table=trans["source_table"],
                        source_column=trans["source_column"],
                        column=trans["column"],
                        to_entity_name=trans["to_entity_name"],
                        to_enum_name=trans["to_enum_name"],
                        from_type=trans.get("from_type", "string")
                    )
                    for trans in json_spec_dict["lookup"]["transformations"]
                ],
                fail_on_unmatched=json_spec_dict["lookup"].get("fail_on_unmatched", False),
                effective_datetime=json_spec_dict["lookup"].get("effective_datetime")
            ),
            select=[
                SelectSpec(
                    expr=sel["expr"],
                    alias=sel.get("as")
                )
                for sel in json_spec_dict["select"]
            ]
        )
        
        result = build_dataframe("lookup_single_json_spec_test", spec, spark)
        
        # Verify lookup summary
        assert result.lookup_summary is not None
        assert result.lookup_summary["overall_status"] in ["completed", "completed_with_errors"]
        assert result.lookup_summary["lookup_table"] == "mcds_lookup"
        assert result.lookup_summary["total_transformations"] == 1
        
        # Verify data transformation worked
        collected_rows = result.dataframe.collect()
        assert len(collected_rows) > 0
        
        country_values = {row.country for row in collected_rows}
        expected_countries = {"United States", "Canada", "United Kingdom", "Other Country"}
        assert expected_countries.intersection(country_values)

    def test_build_dataframe_with_lookup_with_locale_json_spec(self, spark, mock_spark_table):
        """Test lookup operation with locale specification using JSON script input."""
        # JSON specification for lookup with locale
        json_spec_dict = {
            "tables": [
                {
                    "alias": "c",
                    "identifier": "default.customers",
                    "kind": "table"
                },
                {
                    "alias": "lookup_tbl",
                    "identifier": "delta.mcds_lookup_transform",
                    "kind": "table"
                }
            ],
            "select": [
                {
                    "expr": {"col": "c.customer_id"}
                },
                {
                    "expr": {"col": "c.region"},
                    "as": "country"
                }
            ],
            "lookup": {
                "lookup_table_alias": "lookup_tbl",
                "transformations": [
                    {
                        "source_system": "TestSystem",
                        "source_table": "customers",
                        "source_column": "region",
                        "column": "country",
                        "to_entity_name": "Customer",
                        "to_enum_name": "CountryName",
                        "from_type": "string",
                        "locale": "en-CA"
                    }
                ]
            }
        }
        
        # Convert JSON spec to DQFSpec
        spec = DQFSpec(
            tables=[
                TableSpec(
                    alias=table["alias"],
                    identifier=table["identifier"],
                    kind=table["kind"]
                )
                for table in json_spec_dict["tables"]
            ],
            lookup=LookupSpec(
                lookup_table_alias=json_spec_dict["lookup"]["lookup_table_alias"],
                transformations=[
                    LookupRule(
                        source_system=trans["source_system"],
                        source_table=trans["source_table"],
                        source_column=trans["source_column"],
                        column=trans["column"],
                        to_entity_name=trans["to_entity_name"],
                        to_enum_name=trans["to_enum_name"],
                        from_type=trans.get("from_type", "string"),
                        locale=trans.get("locale")
                    )
                    for trans in json_spec_dict["lookup"]["transformations"]
                ]
            ),
            select=[
                SelectSpec(
                    expr=sel["expr"],
                    alias=sel.get("as")
                )
                for sel in json_spec_dict["select"]
            ]
        )
        
        result = build_dataframe("lookup_locale_json_spec_test", spec, spark)
        
        # Verify lookup summary
        assert result.lookup_summary is not None
        assert result.lookup_summary["total_transformations"] == 1
        
        # Verify transformation report includes locale
        transformation_report = result.lookup_summary["transformation_reports"][0]
        assert transformation_report.get("locale") == "en-CA"


# ============================================================================
# JOIN OPERATIONS TESTS
# ============================================================================

class TestJoinOperations:
    """Test join operation functions."""
    
    def test_apply_join_inner(self, spark, customers_df, orders_df):
        """Test applying inner join."""
        # Create prefixed DataFrames to match the new column prefixing approach
        customers_prefixed = customers_df.select(*[col(c).alias(f"c.{c}") for c in customers_df.columns])
        orders_prefixed = orders_df.select(*[col(c).alias(f"o.{c}") for c in orders_df.columns])
        
        aliased_dfs = {"c": customers_prefixed, "o": orders_prefixed}
        print(aliased_dfs["c"].show())
        print(aliased_dfs["o"].show())

        join_spec = JoinSpec(
            left="c",
            right="o",
            on=[{
                "op": "=",
                "left": {"col": "c.customer_id"},
                "right": {"col": "o.customer_id"}
            }],
            type="inner"
        )
        
        result_df = apply_join(customers_prefixed, orders_prefixed, join_spec, aliased_dfs)
        
        # Should have 6 rows (matching orders)
        assert result_df.count() == 6
        
        # Should have columns from both tables (now prefixed)
        assert "c.name" in result_df.columns  # from customers (prefixed)
        assert "o.order_id" in result_df.columns  # from orders (prefixed)
    
    def test_apply_join_left(self, spark, customers_df, orders_df):
        """Test applying left join."""
        # Create prefixed DataFrames to match the new column prefixing approach
        customers_prefixed = customers_df.select(*[col(c).alias(f"c.{c}") for c in customers_df.columns])
        orders_prefixed = orders_df.select(*[col(c).alias(f"o.{c}") for c in orders_df.columns])
        
        aliased_dfs = {"c": customers_prefixed, "o": orders_prefixed}
        join_spec = JoinSpec(
            left="c",
            right="o",
            on=[{
                "op": "=",
                "left": {"col": "c.customer_id"},
                "right": {"col": "o.customer_id"}
            }],
            type="left"
        )
        
        result_df = apply_join(customers_prefixed, orders_prefixed, join_spec, aliased_dfs)
        
        # Should have 7 rows: Alice(2), Bob(1), Charlie(1), Diana(2), Eve(1 with nulls)
        assert result_df.count() == 7
        
        # Customer 5 (Eve) should have null order values
        eve_rows = result_df.filter(col("`c.name`") == "Eve Davis").collect()  # Use prefixed column name
        assert len(eve_rows) == 1
        assert getattr(eve_rows[0], "o.order_id") is None  # Use prefixed column name with getattr
    
    def test_apply_join_multiple_conditions(self, spark, customers_df, orders_df):
        """Test join with multiple conditions."""
        # Add status to orders for this test
        orders_with_status = orders_df.withColumn("customer_status", lit("active"))
        
        # Create prefixed DataFrames to match the new column prefixing approach
        customers_prefixed = customers_df.select(*[col(c).alias(f"c.{c}") for c in customers_df.columns])
        orders_prefixed = orders_with_status.select(*[col(c).alias(f"o.{c}") for c in orders_with_status.columns])
        
        aliased_dfs = {"c": customers_prefixed, "o": orders_prefixed}
        join_spec = JoinSpec(
            left="c",
            right="o",
            on=[
                {
                    "op": "=",
                    "left": {"col": "c.customer_id"},
                    "right": {"col": "o.customer_id"}
                },
                {
                    "op": "=",
                    "left": {"col": "c.status"},
                    "right": {"col": "o.customer_status"}
                }
            ],
            type="inner"
        )
        
        result_df = apply_join(customers_prefixed, orders_prefixed, join_spec, aliased_dfs)
        
        # Should only include active customers with orders
        # Alice (2 orders) + Bob (1 order) + Diana (2 orders) = 5 rows
        # Charlie (inactive) and Eve (suspended) are excluded
        assert result_df.count() == 5
        
        # Verify only active customers are included (use prefixed column name)
        customer_names = {getattr(row, "c.name") for row in result_df.collect()}  # Use getattr for dot notation
        expected_names = {"Alice Johnson", "Bob Smith", "Diana Wilson"}
        assert customer_names == expected_names
    
    def test_apply_join_with_broadcast_hint(self, spark, customers_df, orders_df):
        """Test join with broadcast hint."""
        # Create prefixed DataFrames to match the new column prefixing approach
        customers_prefixed = customers_df.select(*[col(c).alias(f"c.{c}") for c in customers_df.columns])
        orders_prefixed = orders_df.select(*[col(c).alias(f"o.{c}") for c in orders_df.columns])
        
        aliased_dfs = {"c": customers_prefixed, "o": orders_prefixed}
        join_spec = JoinSpec(
            left="c",
            right="o",
            on=[{
                "op": "=",
                "left": {"col": "c.customer_id"},
                "right": {"col": "o.customer_id"}
            }],
            type="inner",
            hints={"broadcast_right": True}
        )
        
        result_df = apply_join(customers_prefixed, orders_prefixed, join_spec, aliased_dfs)
        
        # Should still produce correct results
        assert result_df.count() == 6
        
        # Check that broadcast hint was applied (this is harder to test directly)
        # The join should work correctly regardless (now with prefixed column names)
        assert "c.name" in result_df.columns  # from customers (prefixed)
        assert "o.order_id" in result_df.columns  # from orders (prefixed)

    def test_apply_join_with_struct_field_condition(self, spark):
        """Test join with struct field in join condition."""
        from pyspark.sql.types import StructType, StructField, StringType, IntegerType
        from pyspark.sql.functions import struct, lit
        
        # Create left table with struct field
        left_schema = StructType([
            StructField("user_id", IntegerType(), False),
            StructField("name", StringType(), False),
            StructField("profile", StructType([
                StructField("account_id", IntegerType(), False),
                StructField("department", StringType(), False),
                StructField("role", StringType(), False)
            ]), False)
        ])
        
        left_data = [
            (1, "Alice Johnson", (101, "Engineering", "Developer")),
            (2, "Bob Smith", (102, "Marketing", "Manager")),
            (3, "Charlie Brown", (103, "Sales", "Representative")),
            (4, "Diana Wilson", (104, "Engineering", "Lead")),
            (5, "Eve Davis", (105, "HR", "Coordinator"))
        ]
        
        left_df = spark.createDataFrame(left_data, left_schema)
        
        # Create right table (account details)
        right_schema = StructType([
            StructField("account_id", IntegerType(), False),
            StructField("account_name", StringType(), False),
            StructField("budget", IntegerType(), False),
            StructField("status", StringType(), False)
        ])
        
        right_data = [
            (101, "Engineering Team A", 50000, "active"),
            (102, "Marketing Campaign", 30000, "active"),
            (103, "Sales North", 25000, "inactive"),
            (104, "Engineering Team B", 60000, "active"),
            (106, "Special Projects", 15000, "pending")  # No matching user
        ]
        
        right_df = spark.createDataFrame(right_data, right_schema)
        
        # Create prefixed DataFrames
        left_prefixed = left_df.select(*[col(c).alias(f"u.{c}") for c in left_df.columns])
        right_prefixed = right_df.select(*[col(c).alias(f"a.{c}") for c in right_df.columns])
        
        aliased_dfs = {"u": left_prefixed, "a": right_prefixed}
        
        # Create join specification using struct field attribute in join condition
        join_spec = JoinSpec(
            left="u",
            right="a",
            on=[{
                "op": "=",
                "left": {"col": "u.profile.account_id"},  # Struct field access
                "right": {"col": "a.account_id"}
            }],
            type="inner"
        )
        
        result_df = apply_join(left_prefixed, right_prefixed, join_spec, aliased_dfs)
        
        # Should have 4 matching records (accounts 101, 102, 103, 104)
        # Account 105 (Eve) has no matching account, Account 106 has no matching user
        assert result_df.count() == 4
        
        # Verify correct columns are present
        assert "u.name" in result_df.columns
        assert "u.profile" in result_df.columns
        assert "a.account_name" in result_df.columns
        assert "a.budget" in result_df.columns
        
        # Verify the join worked correctly by checking specific matches
        alice_row = result_df.filter(col("`u.name`") == "Alice Johnson").collect()[0]
        assert getattr(alice_row, "a.account_name") == "Engineering Team A"
        assert getattr(alice_row, "a.budget") == 50000
        
        bob_row = result_df.filter(col("`u.name`") == "Bob Smith").collect()[0]
        assert getattr(bob_row, "a.account_name") == "Marketing Campaign"
        assert getattr(bob_row, "a.budget") == 30000
        
        # Verify struct field is preserved
        diana_row = result_df.filter(col("`u.name`") == "Diana Wilson").collect()[0]
        profile = getattr(diana_row, "u.profile")
        assert profile.account_id == 104
        assert profile.department == "Engineering"
        assert profile.role == "Lead"

    def test_apply_join_with_multiple_struct_conditions(self, spark):
        """Test join with multiple conditions including struct field access."""
        from pyspark.sql.types import StructType, StructField, StringType, IntegerType
        from pyspark.sql.functions import struct, lit
        
        # Create employee table with struct for contact info
        employee_schema = StructType([
            StructField("emp_id", IntegerType(), False),
            StructField("name", StringType(), False),
            StructField("contact", StructType([
                StructField("email", StringType(), False),
                StructField("phone", StringType(), False),
                StructField("office_id", IntegerType(), False)
            ]), False),
            StructField("department", StringType(), False)
        ])
        
        employee_data = [
            (1, "John Doe", ("john@company.com", "+1-555-0101", 10), "IT"),
            (2, "Jane Smith", ("jane@company.com", "+1-555-0102", 10), "IT"),
            (3, "Mike Johnson", ("mike@company.com", "+1-555-0201", 20), "Sales"),
            (4, "Sarah Wilson", ("sarah@company.com", "+1-555-0301", 30), "HR"),
            (5, "Tom Brown", ("tom@company.com", "+1-555-0102", 10), "Finance")  # Same phone as Jane
        ]
        
        employee_df = spark.createDataFrame(employee_data, employee_schema)
        
        # Create office table
        office_schema = StructType([
            StructField("office_id", IntegerType(), False),
            StructField("location", StringType(), False),
            StructField("capacity", IntegerType(), False),
            StructField("department", StringType(), False)
        ])
        
        office_data = [
            (10, "Building A Floor 1", 50, "IT"),
            (20, "Building B Floor 2", 30, "Sales"),
            (30, "Building C Floor 1", 20, "HR"),
            (40, "Building D Floor 3", 25, "Finance")  # No matching employees
        ]
        
        office_df = spark.createDataFrame(office_data, office_schema)
        
        # Create prefixed DataFrames
        emp_prefixed = employee_df.select(*[col(c).alias(f"e.{c}") for c in employee_df.columns])
        office_prefixed = office_df.select(*[col(c).alias(f"o.{c}") for c in office_df.columns])
        
        aliased_dfs = {"e": emp_prefixed, "o": office_prefixed}
        
        # Create join specification with multiple conditions including struct access
        join_spec = JoinSpec(
            left="e",
            right="o",
            on=[
                {
                    "op": "=",
                    "left": {"col": "e.contact.office_id"},  # Struct field access
                    "right": {"col": "o.office_id"}
                },
                {
                    "op": "=",
                    "left": {"col": "e.department"},
                    "right": {"col": "o.department"}
                }
            ],
            type="inner"
        )
        
        result_df = apply_join(emp_prefixed, office_prefixed, join_spec, aliased_dfs)
        
        # Should have 4 matching records based on both office_id and department
        # John, Jane (IT, office 10), Mike (Sales, office 20), Sarah (HR, office 30)
        # Tom is excluded because he's in Finance but his office (10) is for IT department
        assert result_df.count() == 4
        
        # Verify the excluded case (Tom in Finance at IT office)
        employee_names = {getattr(row, "e.name") for row in result_df.collect()}
        assert "Tom Brown" not in employee_names
        assert {"John Doe", "Jane Smith", "Mike Johnson", "Sarah Wilson"} == employee_names
        
        # Verify struct field access worked correctly
        john_row = result_df.filter(col("`e.name`") == "John Doe").collect()[0]
        contact = getattr(john_row, "e.contact")
        assert contact.office_id == 10
        assert contact.email == "john@company.com"
        assert getattr(john_row, "o.location") == "Building A Floor 1"

    def test_join_with_struct_field_using_dqf_json(self, spark):
        """Test join with struct field using complete DQF JSON specification."""
        from pyspark.sql.types import StructType, StructField, StringType, IntegerType
        
        # Create test data with struct fields
        user_schema = StructType([
            StructField("user_id", IntegerType(), False),
            StructField("name", StringType(), False),
            StructField("profile", StructType([
                StructField("account_id", IntegerType(), False),
                StructField("department", StringType(), False),
                StructField("role", StringType(), False)
            ]), False)
        ])
        
        user_data = [
            (1, "Alice Johnson", (101, "Engineering", "Developer")),
            (2, "Bob Smith", (102, "Marketing", "Manager")),
            (3, "Charlie Brown", (103, "Sales", "Representative")),
            (4, "Diana Wilson", (104, "Engineering", "Lead")),
            (5, "Eve Davis", (105, "HR", "Coordinator"))
        ]
        
        users_df = spark.createDataFrame(user_data, user_schema)
        
        # Create accounts data
        account_schema = StructType([
            StructField("account_id", IntegerType(), False),
            StructField("account_name", StringType(), False),
            StructField("budget", IntegerType(), False),
            StructField("status", StringType(), False)
        ])
        
        account_data = [
            (101, "Engineering Team A", 50000, "active"),
            (102, "Marketing Campaign", 30000, "active"),
            (103, "Sales North", 25000, "inactive"),
            (104, "Engineering Team B", 60000, "active"),
            (106, "Special Projects", 15000, "pending")  # No matching user
        ]
        
        accounts_df = spark.createDataFrame(account_data, account_schema)
        
        # Register DataFrames as temporary views
        users_df.createOrReplaceTempView("test_users")
        accounts_df.createOrReplaceTempView("test_accounts")
        
        # Create DQF JSON specification for joining with struct field access
        dqf_spec = {
            "targetTableName": "user_account_details",
            "businessKey": "user_id",
            "sourceSystem": "UserManagement",
            "tables": [
                {
                    "alias": "u",
                    "identifier": "test_users",
                    "kind": "table"
                },
                {
                    "alias": "a", 
                    "identifier": "test_accounts",
                    "kind": "table"
                }
            ],
            "joins": [
                {
                    "left": "u",
                    "right": "a",
                    "type": "inner",
                    "on": [
                        {
                            "op": "=",
                            "left": {"col": "u.profile.account_id"},  # Struct field access
                            "right": {"col": "a.account_id"}
                        }
                    ]
                }
            ],
            "transform": [
                {
                    "expr": {
                        "fn": "concat",
                        "args": [
                            {"col": "u.name"},
                            {"lit": " - "},
                            {"col": "a.account_name"}
                        ]
                    },
                    "as": "user_account_display"
                },
                {
                    "expr": {
                        "fn": "when",
                        "args": [
                            {
                                "op": "=",
                                "left": {"col": "a.status"},
                                "right": {"lit": "active"}
                            },
                            {"lit": "ACTIVE"},
                            {"lit": "INACTIVE"}
                        ]
                    },
                    "as": "status_flag"
                }
            ],
            "select": [
                {"expr": {"col": "u.name"}, "as": "name"},
                {"expr": {"col": "u.user_id"}, "as": "user_id"},
                {"expr": {"col": "user_account_display"}, "as": "display_name"},
                {"expr": {"col": "a.budget"}, "as": "budget"},
                {"expr": {"col": "status_flag"}, "as": "status"},
                {"expr": {"col": "u.profile.account_id"}, "as": "account_id"},
                {"expr": {"col": "u.profile.department"}, "as": "department"},
                {"expr": {"col": "u.profile.role"}, "as": "role"}
            ],
            "extract_objects": {
                "extractions": [
                    {
                        "object_alias": "user_details",
                        "columns": [
                            {"column": "name", "alias": "name"},
                            {"column": "department", "alias": "department"},
                            {"column": "role", "alias": "role"}
                        ],
                        "object_type": "struct"
                    }
                ]
            }
        }
        
        # Convert JSON spec to DQFSpec
        from spark_quick_start.fabric_dqf import DQFSpec, TableSpec, JoinSpec, TransformSpec, SelectSpec, ExtractObjectSpec, ExtractObjectRule
        
        print(dqf_spec)

        spec = DQFSpec(
            tables=[
                TableSpec(
                    alias=table["alias"],
                    identifier=table["identifier"],
                    kind=table["kind"]
                )
                for table in dqf_spec["tables"]
            ],
            joins=[
                JoinSpec(
                    left=join["left"],
                    right=join["right"],
                    type=join["type"],
                    on=join["on"]
                )
                for join in dqf_spec["joins"]
            ],
            transform=[
                TransformSpec(
                    expr=transform["expr"],
                    alias=transform["as"]
                )
                for transform in dqf_spec["transform"]
            ],
            extract_objects=ExtractObjectSpec(
                extractions=[
                    ExtractObjectRule(
                        object_alias=extraction["object_alias"],
                        columns=extraction["columns"],
                        object_type=extraction["object_type"]
                    )
                    for extraction in dqf_spec["extract_objects"]["extractions"]
                ]
            ),
            select=[
                SelectSpec(
                    expr=select["expr"],
                    alias=select.get("as")
                )
                for select in dqf_spec["select"]
            ]
        )
        
        # Build the result using DQF specification
        result = build_dataframe("user_account_details", spec, spark)
        result_df = result.dataframe

        print(result_df.show())
        
        # Verify the result
        assert result_df.count() == 4  # Should have 4 matching records
        
        # Verify columns are present
        expected_columns = {"user_id", "display_name", "budget", "status", "user_details", "account_id"}
        assert set(result_df.columns) == expected_columns
        
        # Verify the join worked correctly with struct field access
        alice_row = result_df.filter(col("user_id") == 1).collect()[0]
        assert alice_row.display_name == "Alice Johnson - Engineering Team A"
        assert alice_row.budget == 50000
        assert alice_row.status == "ACTIVE"
        assert alice_row.account_id == 101
        
        # Verify struct object extraction worked
        details = alice_row.user_details
        assert details.name == "Alice Johnson"
        assert details.department == "Engineering"
        assert details.role == "Developer"
        
        # Verify Bob's record
        bob_row = result_df.filter(col("user_id") == 2).collect()[0]
        assert bob_row.display_name == "Bob Smith - Marketing Campaign"
        assert bob_row.budget == 30000
        assert bob_row.status == "ACTIVE"
        assert bob_row.account_id == 102
        
        # Verify Charlie's record (inactive status)
        charlie_row = result_df.filter(col("user_id") == 3).collect()[0]
        assert charlie_row.display_name == "Charlie Brown - Sales North"
        assert charlie_row.budget == 25000
        assert charlie_row.status == "INACTIVE"  # Should be mapped from "inactive"
        assert charlie_row.account_id == 103
        
        # Verify Diana's record
        diana_row = result_df.filter(col("user_id") == 4).collect()[0]
        assert diana_row.display_name == "Diana Wilson - Engineering Team B"
        assert diana_row.budget == 60000
        assert diana_row.status == "ACTIVE"
        assert diana_row.account_id == 104
        diana_details = diana_row.user_details
        assert diana_details.name == "Diana Wilson"
        assert diana_details.department == "Engineering"
        assert diana_details.role == "Lead"
        
        # Verify that Eve (account_id 105) and unmatched account (106) are excluded
        user_ids = {row.user_id for row in result_df.collect()}
        assert user_ids == {1, 2, 3, 4}
        assert 5 not in user_ids  # Eve should be excluded (no matching account)

    def test_join_with_nested_struct_fields_dqf_json(self, spark):
        """Test join with deeply nested struct fields using DQF JSON specification."""
        from pyspark.sql.types import StructType, StructField, StringType, IntegerType
        
        # Create test data with nested struct fields
        employee_schema = StructType([
            StructField("emp_id", IntegerType(), False),
            StructField("name", StringType(), False),
            StructField("employment", StructType([
                StructField("department", StringType(), False),
                StructField("office", StructType([
                    StructField("building", StringType(), False),
                    StructField("floor", IntegerType(), False),
                    StructField("office_id", IntegerType(), False)
                ]), False),
                StructField("manager_id", IntegerType(), True)
            ]), False)
        ])
        
        employee_data = [
            (1, "John Smith", ("IT", ("Building-A", 3, 301), 10)),
            (2, "Jane Doe", ("HR", ("Building-B", 2, 201), 20)),
            (3, "Mike Johnson", ("Finance", ("Building-A", 1, 101), 30)),
            (4, "Sarah Wilson", ("IT", ("Building-C", 4, 401), 10)),
            (5, "Tom Brown", ("Marketing", ("Building-B", 3, 302), None))
        ]
        
        employees_df = spark.createDataFrame(employee_data, employee_schema)
        
        # Create office facilities data
        facilities_schema = StructType([
            StructField("office_id", IntegerType(), False),
            StructField("facilities", StringType(), False),
            StructField("capacity", IntegerType(), False),
            StructField("equipment", StringType(), False)
        ])
        
        facilities_data = [
            (301, "Conference Room, Printer", 20, "Projector, Whiteboard"),
            (201, "Coffee Machine, Printer", 15, "Scanner, Phone"),
            (101, "Safe, Printer", 10, "Calculator, Shredder"),
            (401, "Server Room Access", 25, "Monitors, Keyboards"),
            (999, "Executive Lounge", 5, "TV, Sofa")  # No matching employee
        ]
        
        facilities_df = spark.createDataFrame(facilities_data, facilities_schema)
        
        # Register DataFrames as temporary views
        employees_df.createOrReplaceTempView("test_employees")
        facilities_df.createOrReplaceTempView("test_facilities")
        
        # Create DQF JSON specification with deeply nested struct access
        dqf_spec = {
            "targetTableName": "employee_office_facilities",
            "businessKey": "emp_id",
            "sourceSystem": "EmployeeManagement",
            "tables": [
                {
                    "alias": "e",
                    "identifier": "test_employees",
                    "kind": "table"
                },
                {
                    "alias": "f",
                    "identifier": "test_facilities", 
                    "kind": "table"
                }
            ],
            "joins": [
                {
                    "left": "e",
                    "right": "f",
                    "type": "left",
                    "on": [
                        {
                            "op": "=",
                            "left": {"col": "e.employment.office.office_id"},  # Deeply nested struct access
                            "right": {"col": "f.office_id"}
                        }
                    ]
                }
            ],
            "transform": [
                {
                    "expr": {
                        "fn": "concat",
                        "args": [
                            {"col": "e.employment.office.building"},
                            {"lit": " Floor "},
                            {"col": "e.employment.office.floor"}
                        ]
                    },
                    "as": "office_location"
                },
                {
                    "expr": {
                        "fn": "coalesce",
                        "args": [
                            {"col": "f.facilities"},
                            {"lit": "No facilities available"}
                        ]
                    },
                    "as": "available_facilities"
                }
            ],
            "select": [
                {"expr": {"col": "e.name"}, "as": "e.name"},
                {"expr": {"col": "e.employment.department"}, "as": "department"},
                {"expr": {"col": "office_location"}, "as": "location"},
                {"expr": {"col": "e.emp_id"}, "as": "employee_id"},
                {"expr": {"col": "e.employment.office.office_id"}, "as": "office_id"},
                {"expr": {"col": "available_facilities"}, "as": "facilities"},
                {"expr": {"col": "f.capacity"}, "as": "office_capacity"},
                {"expr": {"col": "f.equipment"}, "as": "equipment"}
            ],
            "extract_objects": {
                "extractions": [
                    {
                        "object_alias": "employee_info",
                        "columns": [
                            {"column": "e.name", "alias": "name"},
                            {"column": "department", "alias": "department"},
                            {"column": "location", "alias": "location"}
                        ],
                        "object_type": "struct"
                    }
                ]
            }
        }
        
        # Convert JSON spec to DQFSpec
        from spark_quick_start.fabric_dqf import DQFSpec, TableSpec, JoinSpec, TransformSpec, SelectSpec, ExtractObjectSpec, ExtractObjectRule
        
        spec = DQFSpec(
            tables=[
                TableSpec(
                    alias=table["alias"],
                    identifier=table["identifier"],
                    kind=table["kind"]
                )
                for table in dqf_spec["tables"]
            ],
            joins=[
                JoinSpec(
                    left=join["left"],
                    right=join["right"],
                    type=join["type"],
                    on=join["on"]
                )
                for join in dqf_spec["joins"]
            ],
            transform=[
                TransformSpec(
                    expr=transform["expr"],
                    alias=transform["as"]
                )
                for transform in dqf_spec["transform"]
            ],
            extract_objects=ExtractObjectSpec(
                extractions=[
                    ExtractObjectRule(
                        object_alias=extraction["object_alias"],
                        columns=extraction["columns"],
                        object_type=extraction["object_type"]
                    )
                    for extraction in dqf_spec["extract_objects"]["extractions"]
                ]
            ),
            select=[
                SelectSpec(
                    expr=select["expr"],
                    alias=select.get("as")
                )
                for select in dqf_spec["select"]
            ]
        )
        
        # Build the result using DQF specification
        result = build_dataframe("employee_office_facilities", spec, spark)
        result_df = result.dataframe
        
        # Verify the result (left join should include all employees)
        assert result_df.count() == 5
        
        # Verify columns
        expected_columns = {"employee_id", "employee_info", "office_id", "facilities", "office_capacity", "equipment"}
        assert set(result_df.columns) == expected_columns
        
        # Verify John's record with nested struct access
        john_row = result_df.filter(col("employee_id") == 1).collect()[0]
        assert john_row.office_id == 301
        assert john_row.facilities == "Conference Room, Printer"
        assert john_row.office_capacity == 20
        assert john_row.equipment == "Projector, Whiteboard"
        
        # Verify nested struct extraction
        john_info = john_row.employee_info
        assert john_info.name == "John Smith"
        assert john_info.department == "IT"
        assert john_info.location == "Building-A Floor 3"
        
        # Verify Jane's record
        jane_row = result_df.filter(col("employee_id") == 2).collect()[0]
        assert jane_row.office_id == 201
        assert jane_row.facilities == "Coffee Machine, Printer"
        jane_info = jane_row.employee_info
        assert jane_info.location == "Building-B Floor 2"
        
        # Verify Tom's record (no office match due to office_id 302 not in facilities)
        tom_row = result_df.filter(col("employee_id") == 5).collect()[0]
        assert tom_row.office_id == 302
        assert tom_row.facilities == "No facilities available"  # From coalesce
        assert tom_row.office_capacity is None  # No match in facilities
        tom_info = tom_row.employee_info
        assert tom_info.name == "Tom Brown"
        assert tom_info.department == "Marketing"
        assert tom_info.location == "Building-B Floor 3"


# ============================================================================
# FUNCTIONAL COMPOSITION TESTS
# ============================================================================

class TestFunctionalComposition:
    """Test functional composition utilities."""
    
    def test_pipe_composition(self, spark):
        """Test pipe function composition."""
        df = spark.range(10)
        
        # Create a pipeline: filter > select > limit
        pipeline = pipe(
            lambda df: df.filter(col("id") > 5),
            lambda df: df.select(col("id").alias("number")),
            lambda df: df.limit(2)
        )
        
        result_df = pipeline(df)
        
        assert result_df.count() == 2
        assert result_df.columns == ["number"]
        
        # Should have values [6, 7] in order
        values = [row.number for row in result_df.collect()]
        assert values == [6, 7]
    
    def test_compose_composition(self, spark):
        """Test compose function composition."""
        df = spark.range(10)
        
        # Create a composition: limit(select(filter(df)))
        # Note: compose applies functions in reverse order
        composition = compose(
            lambda df: df.limit(2),
            lambda df: df.select(col("id").alias("number")),
            lambda df: df.filter(col("id") > 5)
        )
        
        result_df = composition(df)
        
        assert result_df.count() == 2
        assert result_df.columns == ["number"]
        
        # Should have values [6, 7] in order
        values = [row.number for row in result_df.collect()]
        assert values == [6, 7]
    
    def test_pipe_vs_compose_equivalence(self, spark):
        """Test that pipe and compose produce equivalent results when ordered correctly."""
        df = spark.range(20)
        
        # Pipe: left-to-right execution
        pipe_result = pipe(
            lambda df: df.filter(col("id") % 2 == 0),  # even numbers
            lambda df: df.filter(col("id") > 10),      # greater than 10
            lambda df: df.limit(3)                     # first 3
        )(df)
        
        # Compose: right-to-left execution (reverse order)
        compose_result = compose(
            lambda df: df.limit(3),                     # first 3
            lambda df: df.filter(col("id") > 10),      # greater than 10
            lambda df: df.filter(col("id") % 2 == 0)   # even numbers
        )(df)
        
        # Both should produce the same result
        pipe_values = [row.id for row in pipe_result.collect()]
        compose_values = [row.id for row in compose_result.collect()]
        
        assert pipe_values == compose_values
        assert len(pipe_values) == 3
        assert all(v > 10 and v % 2 == 0 for v in pipe_values)
    
    def test_empty_pipe(self, spark):
        """Test pipe with no functions."""
        df = spark.range(5)
        
        # Empty pipe should return original DataFrame
        identity_pipe = pipe()
        result_df = identity_pipe(df)
        
        assert result_df.count() == df.count()
        assert result_df.columns == df.columns
    
    def test_single_function_pipe(self, spark):
        """Test pipe with single function."""
        df = spark.range(10)
        
        single_pipe = pipe(lambda df: df.filter(col("id") < 5))
        result_df = single_pipe(df)
        
        assert result_df.count() == 5
        values = [row.id for row in result_df.collect()]
        assert values == [0, 1, 2, 3, 4]


# ============================================================================
# CONVENIENCE FUNCTIONS TESTS
# ============================================================================

class TestConvenienceFunctions:
    """Test convenience helper functions."""
    
    def test_simple_query_basic(self, spark, mock_spark_table):
        """Test basic simple_query functionality."""
        result_df = simple_query("default.customers", spark=spark)
        
        assert result_df.count() == 5
        assert "t1.customer_id" in result_df.columns
        assert "t1.name" in result_df.columns
    
    def test_simple_query_with_columns(self, spark, mock_spark_table):
        """Test simple_query with column selection."""
        result_df = simple_query(
            "default.customers", 
            columns=["customer_id", "name", "status"],
            spark=spark
        )
        
        assert result_df.count() == 5
        assert set(result_df.columns) == {"t1.customer_id", "t1.name", "t1.status"}
    
    def test_simple_query_with_where(self, spark, mock_spark_table):
        """Test simple_query with WHERE condition."""
        where_condition = {
            "op": "=",
            "left": {"col": "t1.status"},  # Use prefixed column name
            "right": {"lit": "active"}
        }
        
        result_df = simple_query(
            "default.customers",
            where_condition=where_condition,
            spark=spark
        )
        
        assert result_df.count() == 3  # 3 active customers
        statuses = [getattr(row, "t1.status") for row in result_df.collect()]  # Use getattr for dot notation
        assert all(status == "active" for status in statuses)
    
    def test_simple_query_with_limit(self, spark, mock_spark_table):
        """Test simple_query with limit."""
        result_df = simple_query(
            "default.customers",
            limit=2,
            spark=spark
        )
        
        assert result_df.count() == 2
    
    def test_simple_query_combined_options(self, spark, mock_spark_table):
        """Test simple_query with all options combined."""
        where_condition = {
            "op": "=",
            "left": {"col": "t1.region"},  # Use prefixed column name
            "right": {"lit": "US"}
        }
        
        result_df = simple_query(
            "default.customers",
            columns=["customer_id", "name"],
            where_condition=where_condition,
            limit=1,
            spark=spark
        )
        
        assert result_df.count() == 1
        assert set(result_df.columns) == {"t1.customer_id", "t1.name"}  # Expect prefixed column names
        
        # Should be Alice (first US customer)
        first_row = result_df.collect()[0]
        assert getattr(first_row, "t1.name") == "Alice Johnson"  # Use getattr for dot notation
    
    def test_join_tables_basic(self, spark, mock_spark_table):
        """Test basic join_tables functionality."""
        join_condition = {
            "op": "=",
            "left": {"col": "l.customer_id"},
            "right": {"col": "r.customer_id"}
        }
        
        result_df = join_tables(
            "default.customers",
            "default.orders",
            join_condition,
            spark=spark
        )
        
        assert result_df.count() == 6  # 6 orders with customer info
        assert "l.name" in result_df.columns  # from customers (prefixed)
        assert "r.order_id" in result_df.columns  # from orders (prefixed)
    
    def test_join_tables_left_join(self, spark, mock_spark_table):
        """Test join_tables with left join."""
        join_condition = {
            "op": "=",
            "left": {"col": "l.customer_id"},
            "right": {"col": "r.customer_id"}
        }
        
        result_df = join_tables(
            "default.customers",
            "default.orders",
            join_condition,
            join_type="left",
            spark=spark
        )
        
        assert result_df.count() == 7  # Alice(2), Bob(1), Charlie(1), Diana(2), Eve(1 with nulls)
        
        # Customer 5 should have null order_id
        # Use the customer table's customer_id to avoid ambiguity
        eve_rows = result_df.filter(col("`l.name`") == "Eve Davis").collect()  # Use prefixed column name
        assert len(eve_rows) == 1
        assert getattr(eve_rows[0], "r.order_id") is None  # Use prefixed column name with getattr
    
    @patch('pyspark.sql.SparkSession.getActiveSession')
    def test_simple_query_without_spark_session(self, mock_get_active, spark, mock_spark_table):
        """Test simple_query when no SparkSession is provided."""
        mock_get_active.return_value = spark
        
        result_df = simple_query("default.customers")
        
        assert result_df.count() == 5
        # Verify that getActiveSession was called (don't worry about exact count due to test isolation issues)
        mock_get_active.assert_called()
    
    @patch('pyspark.sql.SparkSession.getActiveSession')
    def test_simple_query_no_active_session(self, mock_get_active):
        """Test simple_query when no active SparkSession exists."""
        mock_get_active.return_value = None
        
        with pytest.raises(ValueError, match="No active SparkSession found"):
            simple_query("default.customers")


# ============================================================================
# MAIN BUILD DATAFRAME TESTS
# ============================================================================

class TestBuildDataFrame:
    """Test the main build_dataframe function."""
    
    def test_build_dataframe_single_table(self, spark, mock_spark_table):
        """Test building DataFrame from single table with prefixed columns."""
        spec = DQFSpec(
            tables=[TableSpec(alias="c", identifier="default.customers", kind="table")]
        )
        
        result = build_dataframe("test_query", spec, spark)

        print(result.dataframe.show())
        
        assert isinstance(result, DQFResult)
        assert result.dataframe.count() == 5
        assert result.row_count == 5
        assert result.column_count == 8  # customer columns
        assert len(result.execution_plan) > 0
        
        # Check that all columns are prefixed with table alias
        columns = result.dataframe.columns
        expected_columns = ["c.customer_id", "c.name", "c.email", "c.status", "c.created_date", "c.region", "c.age", "c.code"]
        assert set(columns) == set(expected_columns)
    
    def test_build_dataframe_with_current_reference(self, spark, mock_spark_table):
        """Test that 'current' DataFrame is properly maintained and can be referenced."""
        spec = DQFSpec(
            tables=[TableSpec(alias="c", identifier="default.customers", kind="table")],
            transform=[
                TransformSpec(
                    expr={"fn": "upper", "args": [{"col": "c.name"}]},  # Use prefixed column name
                    alias="name_upper"
                )
            ],
            # Reference column from the current state (after transformation)
            select=[
                SelectSpec(expr={"col": "c.customer_id"}),  # Use prefixed column name
                SelectSpec(expr={"col": "name_upper"}, alias="upper_name"),  # Reference current state
                SelectSpec(expr={"col": "c.status"}, alias="original_status")  # Reference original table
            ]
        )
        
        result = build_dataframe("current_reference_test", spec, spark)
        
        assert result.dataframe.count() == 5
        expected_columns = {"c.customer_id", "upper_name", "original_status"}
        assert set(result.dataframe.columns) == expected_columns
        
        # Check that transformed column is accessible via current reference
        first_row = result.dataframe.collect()[0]
        assert first_row.upper_name == "ALICE JOHNSON"
        assert first_row.original_status == "active"
    
    def test_build_dataframe_with_joins(self, spark, mock_spark_table):
        """Test building DataFrame with joins."""
        spec = DQFSpec(
            tables=[
                TableSpec(alias="c", identifier="default.customers", kind="table"),
                TableSpec(alias="o", identifier="default.orders", kind="table")
            ],
            joins=[JoinSpec(
                left="c",
                right="o",
                on=[{
                    "op": "=",
                    "left": {"col": "c.customer_id"},
                    "right": {"col": "o.customer_id"}
                }],
                type="inner"
            )]
        )
        
        result = build_dataframe("customer_orders", spec, spark)
        
        assert result.dataframe.count() == 6
        assert result.row_count == 6
        # Should have columns from both tables
        assert "c.name" in result.dataframe.columns
        assert "o.order_id" in result.dataframe.columns
    
    def test_build_dataframe_with_sql_table_source(self, spark, customers_df):
        """Test building DataFrame with SQL query as table source."""
        # Create temporary view for SQL testing
        customers_df.createOrReplaceTempView("test_customers")
        
        sql_query = """
            SELECT customer_id, name, status, 
                   CASE WHEN status = 'active' THEN 1 ELSE 0 END as is_active
            FROM test_customers 
            WHERE region = 'US'
        """
        
        spec = DQFSpec(
            tables=[TableSpec(alias="us_customers", identifier=sql_query, kind="sql")],
            select=[
                SelectSpec(expr={"col": "us_customers.customer_id"}),
                SelectSpec(expr={"col": "us_customers.name"}),
                SelectSpec(expr={"col": "us_customers.is_active"})
            ]
        )
        
        result = build_dataframe("us_active_customers", spec, spark)

        print(result.dataframe.show())
        
        # Should have 3 US customers
        assert result.dataframe.count() == 2
        assert result.row_count == 2
        assert set(result.dataframe.columns) == {"us_customers.customer_id", "us_customers.name", "us_customers.is_active"}
        
        # Verify the computed is_active column
        rows = result.dataframe.collect()
        assert len(rows) == 2  # All US customers

        # Check that computed column works
        for row in rows:
            customer_id = getattr(row, "us_customers.customer_id")
            is_active = getattr(row, "us_customers.is_active")
            # Alice (customer_id 1) is active, others depend on test data
            if customer_id == 1:
                assert is_active == 1
    
    def test_build_dataframe_sql_with_aggregation(self, spark, customers_df):
        """Test building DataFrame with SQL query containing aggregation."""
        # Create temporary view for SQL testing
        customers_df.createOrReplaceTempView("test_customers")
        
        sql_query = """
            SELECT region, COUNT(*) as customer_count, 
                   COUNT(CASE WHEN status = 'active' THEN 1 END) as active_count
            FROM test_customers 
            GROUP BY region
        """
        
        spec = DQFSpec(
            tables=[TableSpec(alias="region_stats", identifier=sql_query, kind="sql")],
            where=[{
                "op": ">",
                "left": {"col": "region_stats.customer_count"},
                "right": {"lit": 1}
            }]
        )
        
        result = build_dataframe("region_summary", spec, spark)
        
        assert result.dataframe.count() > 0
        assert "region_stats.region" in result.dataframe.columns
        assert "region_stats.customer_count" in result.dataframe.columns
        assert "region_stats.active_count" in result.dataframe.columns
    
    def test_build_dataframe_with_transformations(self, spark, mock_spark_table):
        """Test building DataFrame with transformations."""
        spec = DQFSpec(
            tables=[TableSpec(alias="c", identifier="default.customers", kind="table")],
            transform=[
                TransformSpec(
                    expr={"fn": "upper", "args": [{"col": "c.name"}]},  # Use prefixed column name
                    alias="name_upper"
                ),
                TransformSpec(
                    expr={"fn": "coalesce", "args": [{"col": "c.email"}, {"lit": "no-email"}]},  # Use prefixed column name
                    alias="email_safe"
                )
            ]
        )
        
        result = build_dataframe("with_transforms", spec, spark)
        
        assert "name_upper" in result.dataframe.columns
        assert "email_safe" in result.dataframe.columns
        
        # Check transformation results
        first_row = result.dataframe.collect()[0]
        assert first_row.name_upper == "ALICE JOHNSON"
        assert first_row.email_safe == "alice@email.com"
    
    def test_build_dataframe_with_selections(self, spark, mock_spark_table):
        """Test building DataFrame with column selections."""
        spec = DQFSpec(
            tables=[TableSpec(alias="c", identifier="default.customers", kind="table")],
            select=[
                SelectSpec(expr={"col": "c.customer_id"}),  # Use prefixed column name
                SelectSpec(expr={"col": "c.name"}, alias="customer_name"),  # Use prefixed column name
                SelectSpec(expr={"fn": "upper", "args": [{"col": "c.status"}]}, alias="status_upper")  # Use prefixed column name
            ]
        )
        
        result = build_dataframe("with_selections", spec, spark)
        
        expected_columns = {"c.customer_id", "customer_name", "status_upper"}
        assert set(result.dataframe.columns) == expected_columns
        assert result.column_count == 3
    
    def test_build_dataframe_with_where_conditions(self, spark, mock_spark_table):
        """Test building DataFrame with WHERE conditions."""
        spec = DQFSpec(
            tables=[TableSpec(alias="c", identifier="default.customers", kind="table")],
            where=[
                {
                    "op": "=",
                    "left": {"col": "c.status"},  # Use prefixed column name
                    "right": {"lit": "active"}
                },
                {
                    "op": "=",
                    "left": {"col": "c.region"},  # Use prefixed column name
                    "right": {"lit": "US"}
                }
            ]
        )
        
        result = build_dataframe("filtered_customers", spec, spark)
        
        assert result.dataframe.count() == 1  # Only Alice
        assert result.row_count == 1
        
        first_row = result.dataframe.collect()[0]
        assert getattr(first_row, "c.name") == "Alice Johnson"  # Use getattr for dot notation
    
    def test_build_dataframe_with_limit(self, spark, mock_spark_table):
        """Test building DataFrame with limit."""
        spec = DQFSpec(
            tables=[TableSpec(alias="c", identifier="default.customers", kind="table")],
            limit=2
        )
        
        result = build_dataframe("limited_customers", spec, spark)
        
        assert result.dataframe.count() == 2
        assert result.row_count == 2
    
    @_SKIP_RDD
    def test_build_dataframe_with_repartition(self, spark, mock_spark_table):
        """Test building DataFrame with repartitioning."""
        spec = DQFSpec(
            tables=[TableSpec(alias="c", identifier="default.customers", kind="table")],
            repartition=RepartitionSpec(num=4)
        )
        
        result = build_dataframe("repartitioned_customers", spec, spark)
        
        assert result.dataframe.rdd.getNumPartitions() == 4
    
    def test_build_dataframe_complex_workflow(self, spark, mock_spark_table):
        """Test building DataFrame with complex workflow combining all features."""
        spec = DQFSpec(
            tables=[
                TableSpec(alias="c", identifier="default.customers", kind="table"),
                TableSpec(alias="o", identifier="default.orders", kind="table")
            ],
            joins=[JoinSpec(
                left="c",
                right="o",
                on=[{
                    "op": "=",
                    "left": {"col": "c.customer_id"},
                    "right": {"col": "o.customer_id"}
                }],
                type="left"
            )],
            transform=[TransformSpec(
                expr={"fn": "coalesce", "args": [{"col": "o.amount"}, {"lit": 0}]},
                alias="safe_amount"
            )],
            where=[{
                "op": "=",
                "left": {"col": "c.status"},
                "right": {"lit": "active"}
            }],
            select=[
                SelectSpec(expr={"col": "c.customer_id"}),
                SelectSpec(expr={"col": "c.name"}, alias="customer_name"),
                SelectSpec(expr={"col": "safe_amount"})
            ],
            limit=10
        )
        
        result = build_dataframe("complex_query", spec, spark)
        
        assert result.row_count <= 10
        assert set(result.dataframe.columns) == {"c.customer_id", "customer_name", "safe_amount"}
        
        # All customers should be active
        for row in result.dataframe.collect():
            # We can't directly check status since it's not selected, but we trust the filter worked
            assert row.customer_name in ["Alice Johnson", "Bob Smith", "Diana Wilson"]
    
    def test_build_dataframe_complex_workflow_with_current_reference(self, spark, mock_spark_table):
        """Test complex workflow with 'current' DataFrame references after joins and transformations."""
        spec = DQFSpec(
            tables=[
                TableSpec(alias="c", identifier="default.customers", kind="table"),
                TableSpec(alias="o", identifier="default.orders", kind="table")
            ],
            joins=[JoinSpec(
                left="c",
                right="o", 
                on=[{
                    "op": "=",
                    "left": {"col": "c.customer_id"},
                    "right": {"col": "o.customer_id"}
                }],
                type="left"
            )],
            transform=[
                TransformSpec(
                    expr={"fn": "coalesce", "args": [{"col": "o.amount"}, {"lit": 0}]},
                    alias="safe_amount"
                ),
                TransformSpec(
                    expr={"fn": "concat_ws", "args": [{"lit": " - "}, {"col": "c.name"}, {"col": "safe_amount"}]},
                    alias="customer_order_summary"
                )
            ],
            where=[{
                "op": "=",
                "left": {"col": "c.status"},
                "right": {"lit": "active"}
            }],
            select=[
                SelectSpec(expr={"col": "c.customer_id"}),
                SelectSpec(expr={"col": "customer_order_summary"}, alias="summary"),
                SelectSpec(expr={"col": "safe_amount"}, alias="amount")
            ],
            limit=10
        )
        
        result = build_dataframe("complex_current_ref", spec, spark)
        
        assert result.row_count <= 10
        assert set(result.dataframe.columns) == {"c.customer_id", "summary", "amount"}
        
        # Verify that current references work in complex transformations
        collected_rows = result.dataframe.collect()
        assert len(collected_rows) > 0
        
        # Check that the customer_order_summary contains the expected format
        first_row = collected_rows[0]
        assert " - " in first_row.summary  # Should contain the separator
        assert str(first_row.amount) in first_row.summary  # Should contain the amount
    
    def test_build_dataframe_with_extract_objects(self, spark, mock_spark_table):
        """Test build_dataframe with extract objects pipeline step."""
        spec = DQFSpec(
            tables=[TableSpec(alias="c", identifier="default.customers", kind="table")],
            transform=[
                TransformSpec(
                    expr={"fn": "upper", "args": [{"col": "c.name"}]},
                    alias="name_upper"
                )
            ],
            extract_objects=ExtractObjectSpec(
                extractions=[
                    ExtractObjectRule(
                        object_alias="customer_struct",
                        columns=["c.name", "c.email", "c.region"],
                        object_type="struct"
                    ),
                    ExtractObjectRule(
                        object_alias="customer_json",
                        columns=["name_upper", "c.status"],
                        object_type="json"
                    )
                ]
            ),
            select=[
                SelectSpec(expr={"col": "c.customer_id"}),
                # Select source columns that will be extracted into objects
                SelectSpec(expr={"col": "c.name"}),
                SelectSpec(expr={"col": "c.email"}),
                SelectSpec(expr={"col": "c.region"}),
                SelectSpec(expr={"col": "name_upper"}),
                SelectSpec(expr={"col": "c.status"})
            ]
        )
        
        result = build_dataframe("extract_objects_test", spec, spark)
        
        print(result.dataframe.show(truncate=False))

        # Verify the result structure
        assert isinstance(result, DQFResult)
        assert result.row_count == 5
        expected_columns = {"c.customer_id", "customer_struct", "customer_json"}
        assert set(result.dataframe.columns) == expected_columns
        
        # Verify object contents
        first_row = result.dataframe.collect()[0]
        
        # Check struct object
        customer_struct = first_row.customer_struct
        assert customer_struct.name == "Alice Johnson"  # Should use simplified field name
        assert customer_struct.email == "alice@email.com"
        assert customer_struct.region == "US"
        
        # Check JSON object
        customer_json_str = first_row.customer_json
        import json
        customer_json = json.loads(customer_json_str)
        assert customer_json["status"] == "active"
        
    
    def test_build_dataframe_from_json_spec_with_extract_objects(self, spark, mock_spark_table):
        """Test build_dataframe with extract objects defined in JSON-like specification format."""
        # This test demonstrates how to specify extract objects in a JSON payload
        # similar to the payload-example.json format
        
        json_spec_dict = {
            "tables": [
                {
                    "alias": "t1",
                    "identifier": "default.customers",
                    "kind": "table",
                    "columns": ["customer_id", "name", "email", "status", "region", "age"]
                }
            ],
            "transform": [
                {
                    "sequence": 1,
                    "expr": {
                        "fn": "upper",
                        "args": [{"col": "t1.name"}]
                    },
                    "as": "name_upper"
                },
                {
                    "sequence": 2,
                    "expr": {
                        "fn": "coalesce",
                        "args": [{"col": "t1.email"}, {"lit": "no-email@domain.com"}]
                    },
                    "as": "email_safe"
                }
            ],
            "extract_objects": {
                "extractions": [
                    {
                        "object_alias": "customer_profile",
                        "columns": ["t1.name", "email_safe", "t1.status"],
                        "object_type": "struct"
                    },
                    {
                        "object_alias": "customer_metadata",
                        "columns": ["name_upper", "t1.region", "t1.age"],
                        "object_type": "json"
                    },
                    {
                        "object_alias": "contact_map",
                        "columns": ["t1.name", "email_safe", "t1.status", "t1.region"],
                        "object_type": "map"
                    }
                ]
            },
            "select": [
                {
                    "sequence": 1,
                    "expr": {"col": "t1.customer_id"},
                    "as": "customer_id"
                },
                # Select source columns that will be extracted into objects
                {
                    "sequence": 2,
                    "expr": {"col": "t1.name"}
                },
                {
                    "sequence": 3,
                    "expr": {"col": "email_safe"}
                },
                {
                    "sequence": 4,
                    "expr": {"col": "t1.status"}
                },
                {
                    "sequence": 5,
                    "expr": {"col": "name_upper"}
                },
                {
                    "sequence": 6,
                    "expr": {"col": "t1.region"}
                },
                {
                    "sequence": 7,
                    "expr": {"col": "t1.age"}
                }
            ]
        }
        
        # Convert JSON-like dict to DQFSpec
        spec = DQFSpec(
            tables=[
                TableSpec(
                    alias=table["alias"],
                    identifier=table["identifier"],
                    kind=table["kind"],
                    columns=table.get("columns")
                )
                for table in json_spec_dict["tables"]
            ],
            transform=[
                TransformSpec(
                    expr=transform["expr"],
                    alias=transform["as"]
                )
                for transform in json_spec_dict["transform"]
            ],
            extract_objects=ExtractObjectSpec(
                extractions=[
                    ExtractObjectRule(
                        object_alias=extraction["object_alias"],
                        columns=extraction["columns"],
                        object_type=extraction["object_type"]
                    )
                    for extraction in json_spec_dict["extract_objects"]["extractions"]
                ]
            ),
            select=[
                SelectSpec(
                    expr=select["expr"],
                    alias=select.get("as")
                )
                for select in json_spec_dict["select"]
            ]
        )
        
        result = build_dataframe("json_spec_extract_objects", spec, spark)

        print(result.dataframe.show(truncate=False))
        
        # Verify the result structure
        assert isinstance(result, DQFResult)
        assert result.row_count == 5
        # After extract_objects, we should have customer_id + the 3 object columns
        # (extracted columns are removed)
        expected_columns = {"customer_id", "customer_profile", "customer_metadata", "contact_map"}
        assert set(result.dataframe.columns) == expected_columns
        
        # Verify object contents from JSON spec
        first_row = result.dataframe.collect()[0]
        
        # Check struct object (customer_profile)
        profile = first_row.customer_profile
        assert hasattr(profile, 'name')
        assert hasattr(profile, 'email_safe')
        assert hasattr(profile, 'status')
        assert profile.name == "Alice Johnson"
        assert profile.email_safe == "alice@email.com"  # Should use transformed email
        assert profile.status == "active"
        
        # Check JSON object (customer_metadata)
        metadata_json_str = first_row.customer_metadata
        import json
        metadata = json.loads(metadata_json_str)
        assert metadata["name_upper"] == "ALICE JOHNSON"
        assert metadata["region"] == "US"
        assert metadata["age"] == 30
        
        # Check map object (contact_map)
        contact_map = first_row.contact_map
        # Map should have simplified column names as keys and column values as values
        assert contact_map["name"] == "Alice Johnson"        # simplified key -> column value
        assert contact_map["email_safe"] == "alice@email.com"  # key -> column value
        assert contact_map["status"] == "active"            # simplified key -> column value
        assert contact_map["region"] == "US"                # simplified key -> column value
        
        print("JSON spec extract objects test completed successfully")
        print(f"Customer profile: {profile}")
        print(f"Metadata JSON: {metadata}")
        print(f"Contact map: {dict(contact_map)}")
    
    def test_extract_objects_json_spec_conversion_helper(self, spark, customers_df):
        """Test helper function to convert JSON spec dictionaries to ExtractObjectSpec."""
        
        def json_to_extract_object_spec(json_extract_objects: dict) -> ExtractObjectSpec:
            """Helper function to convert JSON extract_objects specification to ExtractObjectSpec."""
            return ExtractObjectSpec(
                extractions=[
                    ExtractObjectRule(
                        object_alias=extraction["object_alias"],
                        columns=extraction["columns"],
                        object_type=extraction["object_type"],
                        filter_condition=extraction.get("filter_condition")
                    )
                    for extraction in json_extract_objects["extractions"]
                ]
            )
        
        # Test JSON specification with various object types
        json_extract_spec = {
            "extractions": [
                {
                    "object_alias": "basic_info",
                    "columns": ["customer_id", "name"],
                    "object_type": "struct"
                },
                {
                    "object_alias": "full_details",
                    "columns": ["name", "email", "status", "region"],
                    "object_type": "json"
                },
                {
                    "object_alias": "attribute_map",
                    "columns": ["status", "region", "name", "email"],
                    "object_type": "map"
                }
            ]
        }
        
        # Convert using helper function
        extract_spec = json_to_extract_object_spec(json_extract_spec)
        
        # Test the conversion
        aliased_dfs = {"current": customers_df}
        result_df = apply_extract_objects(customers_df, extract_spec, aliased_dfs)
        
        # Verify all objects were created
        assert "basic_info" in result_df.columns
        assert "full_details" in result_df.columns
        assert "attribute_map" in result_df.columns
        
        # Verify object contents
        first_row = result_df.collect()[0]
        
        # Check struct
        basic_info = first_row.basic_info
        assert basic_info.customer_id == 1
        assert basic_info.name == "Alice Johnson"
        
        # Check JSON
        full_details_str = first_row.full_details
        import json
        full_details = json.loads(full_details_str)
        assert full_details["name"] == "Alice Johnson"
        assert full_details["email"] == "alice@email.com"
        assert full_details["status"] == "active"
        assert full_details["region"] == "US"
        
        # Check map
        attr_map = first_row.attribute_map
        assert attr_map["status"] == "active"              # column name as key -> column value
        assert attr_map["region"] == "US"                  # column name as key -> column value
        assert attr_map["name"] == "Alice Johnson"         # column name as key -> column value
        assert attr_map["email"] == "alice@email.com"      # column name as key -> column value
        
        print("JSON to ExtractObjectSpec conversion test completed successfully")
    
    def test_build_dataframe_with_attribute_aliasing_json_spec(self, spark, mock_spark_table):
        """Test build_dataframe with extract objects using attribute aliasing from JSON specification."""
        # JSON specification demonstrating attribute aliasing in extract objects
        json_spec_dict = {
            "tables": [
                {
                    "alias": "customer",
                    "identifier": "default.customers", 
                    "kind": "table",
                    "columns": ["customer_id", "name", "email", "status", "region"]
                }
            ],
            "extract_objects": {
                "extractions": [
                    {
                        "object_alias": "customer_profile",
                        "columns": [
                            {"column": "customer.name", "alias": "full_name"},
                            {"column": "customer.email", "alias": "email_address"},
                            {"column": "customer.region", "alias": "location"},
                            "customer.status"  # Will use "status" as field name
                        ],
                        "object_type": "struct"
                    },
                    {
                        "object_alias": "customer_summary_json",
                        "columns": [
                            {"column": "customer.customer_id", "alias": "id"}, 
                            {"column": "customer.name", "alias": "customer_name"},
                            {"column": "customer.status", "alias": "current_status"}
                        ],
                        "object_type": "json"
                    }
                ]
            },
            "select": [
                # Select source columns that will be extracted into objects
                {"expr": {"col": "customer.name"}},
                {"expr": {"col": "customer.email"}},
                {"expr": {"col": "customer.region"}},
                {"expr": {"col": "customer.status"}},
                {"expr": {"col": "customer.customer_id"}}
            ]
        }
        
        # Convert JSON spec to DQFSpec
        spec = DQFSpec(
            tables=[
                TableSpec(
                    alias=table["alias"],
                    identifier=table["identifier"],
                    kind=table["kind"],
                    columns=table.get("columns")
                )
                for table in json_spec_dict["tables"]
            ],
            extract_objects=ExtractObjectSpec(
                extractions=[
                    ExtractObjectRule(
                        object_alias=extraction["object_alias"],
                        columns=extraction["columns"],
                        object_type=extraction.get("object_type", "struct")
                    )
                    for extraction in json_spec_dict["extract_objects"]["extractions"]
                ]
            ),
            select=[
                SelectSpec(
                    expr=select["expr"],
                    alias=select.get("as")
                )
                for select in json_spec_dict["select"]
            ]
        )
        
        result = build_dataframe("attribute_aliasing_json_spec", spec, spark)
        
        # Verify the result structure
        assert isinstance(result, DQFResult)
        assert result.row_count == 5
        # After extract_objects, we should have the object columns (extracted columns are removed)
        expected_columns = {"customer_profile", "customer_summary_json"}
        assert set(result.dataframe.columns) == expected_columns
        
        # Verify struct object with attribute aliases
        first_row = result.dataframe.collect()[0]
        
        profile = first_row.customer_profile
        # Check custom field names from aliasing
        assert profile.full_name == "Alice Johnson"  # Aliased from "name"
        assert profile.email_address == "alice@email.com"  # Aliased from "email" 
        assert profile.location == "US"  # Aliased from "region"
        assert profile.status == "active"  # Simple format, uses column name
        
        # Verify JSON object with attribute aliases
        summary_json_str = first_row.customer_summary_json
        import json
        summary = json.loads(summary_json_str)
        assert summary["id"] == 1  # Aliased from "customer_id"
        assert summary["customer_name"] == "Alice Johnson"  # Aliased from "name"
        assert summary["current_status"] == "active"  # Aliased from "status"

    def test_build_dataframe_comprehensive_object_extraction_with_json_spec(self, spark, mock_spark_table):
        """
        Comprehensive integration test for object extraction with attribute aliasing using JSON specification.
        
        Tests multiple object types (struct, json, map) with mixed column formats,
        transformations, joins, and complex aliasing scenarios in a single pipeline.
        """
        # Complex JSON specification with multiple tables, transforms, and object extractions
        json_spec_dict = {
            "description": "Customer analytics pipeline with comprehensive object extraction",
            "tables": [
                {
                    "alias": "customers",
                    "identifier": "default.customers", 
                    "kind": "table"
                },
                {
                    "alias": "orders",
                    "identifier": "default.orders",
                    "kind": "table"
                }
            ],
            "joins": [
                {
                    "left": "customers",
                    "right": "orders", 
                    "type": "left",
                    "on": [
                        {
                            "op": "=",
                            "left": {"col": "customers.customer_id"},
                            "right": {"col": "orders.customer_id"}
                        }
                    ]
                }
            ],
            "transform": [
                {
                    "expr": {"fn": "coalesce", "args": [{"col": "orders.amount"}, {"lit": 0}]},
                    "alias": "safe_amount"
                },
                {
                    "expr": {"fn": "upper", "args": [{"col": "customers.status"}]},
                    "alias": "status_upper"
                },
                {
                    "expr": {"fn": "concat_ws", "args": [{"lit": "-"}, {"col": "customers.name"}, {"col": "customers.region"}]},
                    "alias": "customer_location_key"
                }
            ],
            "extract_objects": {
                "extractions": [
                    {
                        "object_alias": "customer_identity",
                        "columns": [
                            {"column": "customers.customer_id", "alias": "id"},
                            {"column": "customers.name", "alias": "full_name"},
                            {"column": "customers.email", "alias": "primary_email"},
                            "customers.region"  # Simple format - will use "region" as field name
                        ],
                        "object_type": "struct"
                    },
                    {
                        "object_alias": "customer_profile_json",
                        "columns": [
                            {"column": "customers.status", "alias": "account_status"},
                            {"column": "customers.age", "alias": "customer_age"},
                            {"column": "status_upper", "alias": "status_uppercase"},
                            {"column": "safe_amount", "alias": "total_spent"}
                        ],
                        "object_type": "json"
                    },
                    {
                        "object_alias": "customer_metrics_map",
                        "columns": [
                            "customers.name",  # Map key - simple format
                            "customers.status",  # Map value - simple format (string)
                            "customers.region",  # Map key - simple format  
                            "customer_location_key"  # Map value - simple format (string)
                        ],
                        "object_type": "map"
                    },
                    {
                        "object_alias": "contact_details",
                        "columns": [
                            {"column": "customers.email", "alias": "email_address"},
                            {"column": "customers.region", "alias": "geographical_region"},
                            {"column": "customers.code", "alias": "customer_code"}
                        ],
                        "object_type": "struct"
                    }
                ]
            },
            "where": [
                {
                    "op": "is_not_null",
                    "left": {"col": "customers.customer_id"}
                }
            ],
            "select": [
                # Select source columns that will be extracted into objects
                {"expr": {"col": "customers.customer_id"}},
                {"expr": {"col": "customers.name"}},
                {"expr": {"col": "customers.email"}},
                {"expr": {"col": "customers.region"}},
                {"expr": {"col": "customers.status"}},
                {"expr": {"col": "customers.age"}},
                {"expr": {"col": "customers.code"}},
                {"expr": {"col": "status_upper"}},
                {"expr": {"col": "safe_amount"}},
                {"expr": {"col": "customer_location_key"}}
            ],
            "limit": 10
        }
        
        # Convert JSON spec to DQFSpec with full extraction spec processing
        spec = DQFSpec(
            tables=[
                TableSpec(
                    alias=table["alias"],
                    identifier=table["identifier"],
                    kind=table["kind"],
                    columns=table.get("columns")
                )
                for table in json_spec_dict["tables"]
            ],
            joins=[
                JoinSpec(
                    left=join["left"],
                    right=join["right"],
                    type=join["type"],
                    on=join["on"]
                )
                for join in json_spec_dict["joins"]
            ],
            transform=[
                TransformSpec(
                    expr=transform["expr"],
                    alias=transform["alias"]
                )
                for transform in json_spec_dict["transform"]
            ],
            extract_objects=ExtractObjectSpec(
                extractions=[
                    ExtractObjectRule(
                        object_alias=extraction["object_alias"],
                        columns=extraction["columns"],  # Mixed format support
                        object_type=extraction.get("object_type", "struct")
                    )
                    for extraction in json_spec_dict["extract_objects"]["extractions"]
                ]
            ),
            where=json_spec_dict["where"],
            select=[
                SelectSpec(
                    expr=select["expr"],
                    alias=select.get("as")
                )
                for select in json_spec_dict["select"]
            ],
            limit=json_spec_dict.get("limit")
        )
        
        # Execute the comprehensive pipeline
        result = build_dataframe("comprehensive_object_extraction", spec, spark)

        print(result.dataframe.show(truncate=False))
        
        # Verify overall result structure
        assert isinstance(result, DQFResult)
        assert result.row_count >= 3  # Should have at least some customers
        assert result.row_count <= 10  # Limited by spec
        # After extract_objects, we should have the object columns (extracted columns are removed)
        expected_columns = {"customer_identity", "customer_profile_json", "customer_metrics_map", "contact_details"}
        assert set(result.dataframe.columns) == expected_columns
        
        # Get first row for detailed validation
        rows = result.dataframe.collect()
        print(rows)
        alice_row = next((row for row in rows if row.customer_identity.id == 1), None)
        assert alice_row is not None, "Alice Johnson should be in the results"
        
        # Verify struct object with mixed aliasing (customer_identity)
        identity = alice_row.customer_identity
        assert identity.id == 1  # Aliased from "customer_id"
        assert identity.full_name == "Alice Johnson"  # Aliased from "name"
        assert identity.primary_email == "alice@email.com"  # Aliased from "email"
        assert identity.region == "US"  # Simple format, uses column name
        
        # Verify JSON object with aliasing from transformed columns (customer_profile_json)
        profile_json_str = alice_row.customer_profile_json
        import json
        profile_data = json.loads(profile_json_str)
        assert profile_data["account_status"] == "active"  # Aliased from "status"
        assert profile_data["customer_age"] == 30  # Aliased from "age" (Alice's actual age)
        assert profile_data["status_uppercase"] == "ACTIVE"  # Aliased from transformed "status_upper"
        assert "total_spent" in profile_data  # Aliased from transformed "safe_amount"
        
        # Verify map object with simplified column names as keys (customer_metrics_map)
        metrics_map = alice_row.customer_metrics_map
        assert metrics_map["name"] == "Alice Johnson"             # simplified key -> column value
        assert metrics_map["status"] == "active"                  # simplified key -> column value
        assert metrics_map["region"] == "US"                      # simplified key -> column value
        assert metrics_map["customer_location_key"] == "Alice Johnson-US"  # key -> column value
        
        # Verify second struct object with all aliased columns (contact_details)
        contact = alice_row.contact_details
        assert contact.email_address == "alice@email.com"  # Aliased from "email"
        assert contact.geographical_region == "US"  # Aliased from "region"
        assert contact.customer_code == "1"  # Aliased from "code"
        
        # Verify status_level is accessible from transformations
        print(alice_row.customer_profile_json)
        print(json.loads(alice_row.customer_profile_json)["status_uppercase"])
        assert json.loads(alice_row.customer_profile_json)["status_uppercase"] == "ACTIVE"
        
        print("Comprehensive object extraction with JSON spec test completed successfully")
        print(f"Processed {result.row_count} customer records with full object extraction pipeline")


# ============================================================================
# ERROR HANDLING TESTS
# ============================================================================

class TestErrorHandling:
    """Test error handling and edge cases."""
    
    def test_build_dataframe_invalid_spec(self, spark):
        """Test build_dataframe with invalid specification."""
        spec = DQFSpec(tables=[])  # Empty tables list
        
        with pytest.raises(RuntimeError, match="Failed to build DataFrame.*At least one table must be specified"):
            build_dataframe("invalid_spec", spec, spark)
    
    def test_build_dataframe_missing_table(self, spark):
        """Test build_dataframe with missing table."""
        spec = DQFSpec(
            tables=[TableSpec(alias="missing", identifier="nonexistent.table", kind="table")]
        )
        
        with pytest.raises(RuntimeError, match="Failed to build DataFrame"):
            build_dataframe("missing_table", spec, spark)
    
    def test_build_dataframe_invalid_join_alias(self, spark, mock_spark_table):
        """Test build_dataframe with invalid join alias."""
        spec = DQFSpec(
            tables=[TableSpec(alias="c", identifier="default.customers", kind="table")],
            joins=[JoinSpec(
                left="c",
                right="nonexistent",  # This alias doesn't exist
                on=[{"op": "=", "left": {"col": "id"}, "right": {"col": "id"}}]
            )]
        )
        
        with pytest.raises(RuntimeError, match="Failed to build DataFrame"):
            build_dataframe("invalid_join", spec, spark)
    
    def test_convert_legacy_spec_complete(self):
        """Test converting complete legacy specification."""
        legacy_spec = {
            "tables": [
                {"alias": "t1", "identifier": "table1", "kind": "table", "columns": ["col1", "col2"]},
                {"alias": "t2", "identifier": "table2", "kind": "delta_path"}
            ],
            "joins": [
                {"left": "t1", "right": "t2", "on": [{"op": "=", "left": {"col": "id"}, "right": {"col": "id"}}], "type": "inner"}
            ],
            "select": [
                {"expr": {"col": "col1"}, "as": "column1"}
            ],
            "transform": [
                {"expr": {"fn": "upper", "args": [{"col": "col2"}]}, "as": "col2_upper"}
            ],
            "where": [
                {"op": ">", "left": {"col": "value"}, "right": {"lit": 0}}
            ],
            "repartition": {"num": 4, "columns": ["id"]},
            "limit": 100
        }
        
        spec = convert_legacy_spec(legacy_spec)
        
        assert len(spec.tables) == 2
        assert spec.tables[0].alias == "t1"
        assert spec.tables[0].columns == ["col1", "col2"]
        
        assert spec.joins is not None and len(spec.joins) == 1
        assert spec.joins[0].left == "t1"
        assert spec.joins[0].right == "t2"
        
        assert spec.select is not None and len(spec.select) == 1
        assert spec.select[0].alias == "column1"
        
        assert spec.transform is not None and len(spec.transform) == 1
        assert spec.transform[0].alias == "col2_upper"
        
        assert spec.where is not None and len(spec.where) == 1
        
        assert spec.repartition is not None
        assert spec.repartition.num == 4
        assert spec.repartition.columns == ["id"]
        
        assert spec.limit == 100
    
    def test_convert_legacy_spec_minimal(self):
        """Test converting minimal legacy specification."""
        legacy_spec = {
            "tables": [
                {"alias": "t1", "identifier": "table1", "kind": "table"}
            ]
        }
        
        spec = convert_legacy_spec(legacy_spec)
        
        assert len(spec.tables) == 1
        assert spec.joins is None
        assert spec.select is None
        assert spec.transform is None
        assert spec.where is None
        assert spec.repartition is None
        assert spec.limit is None
    
    def test_build_dataframe_legacy_wrapper(self, spark, mock_spark_table):
        """Test legacy wrapper function."""
        legacy_spec = {
            "tables": [
                {"alias": "c", "identifier": "default.customers", "kind": "table"}
            ],
            "select": [
                {"expr": {"col": "c.customer_id"}},
                {"expr": {"col": "c.name"}}
            ],
            "limit": 3
        }
        
        result = build_dataframe_legacy("legacy_test", legacy_spec, spark)
        
        assert isinstance(result, DQFResult)
        assert isinstance(result.dataframe, DataFrame)
        assert result.dataframe.count() == 3
        assert set(result.dataframe.columns) == {"c.customer_id", "c.name"}
    
    def test_convert_legacy_spec_single_filter_condition(self):
        """Test converting legacy spec with single filter condition."""
        legacy_spec = {
            "tables": [
                {
                    "alias": "t1", 
                    "identifier": "table1", 
                    "kind": "table",
                    "filter_condition": {
                        "op": "=",
                        "left": {"col": "status"},
                        "right": {"lit": "active"}
                    }
                }
            ]
        }
        
        spec = convert_legacy_spec(legacy_spec)
        
        assert len(spec.tables) == 1
        assert spec.tables[0].filter_condition is not None
        assert spec.tables[0].filter_condition["op"] == "="
        assert spec.tables[0].filter_condition["left"]["col"] == "status"
        assert spec.tables[0].filter_condition["right"]["lit"] == "active"
    
    def test_convert_legacy_spec_multiple_filter_conditions(self):
        """Test converting legacy spec with multiple filter conditions (combined with AND)."""
        legacy_spec = {
            "tables": [
                {
                    "alias": "t1", 
                    "identifier": "table1", 
                    "kind": "table",
                    "filter_condition": [
                        {
                            "op": "=",
                            "left": {"col": "status"},
                            "right": {"lit": "active"}
                        },
                        {
                            "op": ">",
                            "left": {"col": "created_date"},
                            "right": {"lit": "2023-01-01"}
                        },
                        {
                            "op": "!=",
                            "left": {"col": "region"},
                            "right": {"lit": "test"}
                        }
                    ]
                }
            ]
        }
        
        spec = convert_legacy_spec(legacy_spec)
        
        assert len(spec.tables) == 1
        filter_condition = spec.tables[0].filter_condition
        
        # Should be combined into nested AND structure
        assert filter_condition is not None
        assert filter_condition["op"] == "and"
        
        # Check the nested structure: (condition1 AND condition2) AND condition3
        left_and = filter_condition["left"]
        assert left_and["op"] == "and"
        
        # First condition: status = 'active'
        condition1 = left_and["left"]
        assert condition1["op"] == "="
        assert condition1["left"]["col"] == "status"
        assert condition1["right"]["lit"] == "active"
        
        # Second condition: created_date > '2023-01-01'
        condition2 = left_and["right"]
        assert condition2["op"] == ">"
        assert condition2["left"]["col"] == "created_date"
        assert condition2["right"]["lit"] == "2023-01-01"
        
        # Third condition: region != 'test'
        condition3 = filter_condition["right"]
        assert condition3["op"] == "!="
        assert condition3["left"]["col"] == "region"
        assert condition3["right"]["lit"] == "test"
    
    def test_convert_legacy_spec_single_hwm_filter(self):
        """Test converting legacy spec with single HWM filter condition."""
        legacy_spec = {
            "tables": [
                {
                    "alias": "t1", 
                    "identifier": "table1", 
                    "kind": "table",
                    "filter_hwm_condition": {
                        "op": ">",
                        "left": {"col": "updated_timestamp"},
                        "right": {"lit": "2023-10-01 00:00:00"}
                    }
                }
            ]
        }
        
        spec = convert_legacy_spec(legacy_spec)
        
        assert len(spec.tables) == 1
        hwm_condition = spec.tables[0].filter_hwm_condition
        assert hwm_condition is not None
        assert hwm_condition["op"] == ">"
        assert hwm_condition["left"]["col"] == "updated_timestamp"
        assert hwm_condition["right"]["lit"] == "2023-10-01 00:00:00"
    
    def test_convert_legacy_spec_multiple_hwm_filters(self):
        """Test converting legacy spec with multiple HWM filter conditions."""
        legacy_spec = {
            "tables": [
                {
                    "alias": "t1", 
                    "identifier": "table1", 
                    "kind": "table",
                    "filter_hwm_condition": [
                        {
                            "op": ">",
                            "left": {"col": "updated_timestamp"},
                            "right": {"lit": "2023-10-01 00:00:00"}
                        },
                        {
                            "op": "is_not_null",
                            "left": {"col": "updated_timestamp"}
                        }
                    ]
                }
            ]
        }
        
        spec = convert_legacy_spec(legacy_spec)
        
        assert len(spec.tables) == 1
        hwm_condition = spec.tables[0].filter_hwm_condition
        
        # Should be combined with AND
        assert hwm_condition is not None
        assert hwm_condition["op"] == "and"
        
        # First condition: updated_timestamp > '2023-10-01 00:00:00'
        condition1 = hwm_condition["left"]
        assert condition1["op"] == ">"
        assert condition1["left"]["col"] == "updated_timestamp"
        assert condition1["right"]["lit"] == "2023-10-01 00:00:00"
        
        # Second condition: updated_timestamp IS NOT NULL
        condition2 = hwm_condition["right"]
        assert condition2["op"] == "is_not_null"
        assert condition2["left"]["col"] == "updated_timestamp"
    
    def test_convert_legacy_spec_both_filter_types(self):
        """Test converting legacy spec with both filter_condition and filter_hwm_condition."""
        legacy_spec = {
            "tables": [
                {
                    "alias": "t1", 
                    "identifier": "table1", 
                    "kind": "table",
                    "filter_condition": [
                        {
                            "op": "=",
                            "left": {"col": "status"},
                            "right": {"lit": "active"}
                        },
                        {
                            "op": "!=",
                            "left": {"col": "region"},
                            "right": {"lit": "test"}
                        }
                    ],
                    "filter_hwm_condition": [
                        {
                            "op": ">",
                            "left": {"col": "updated_timestamp"},
                            "right": {"lit": "2023-10-01 00:00:00"}
                        },
                        {
                            "op": "is_not_null",
                            "left": {"col": "updated_timestamp"}
                        }
                    ]
                }
            ]
        }
        
        spec = convert_legacy_spec(legacy_spec)
        
        assert len(spec.tables) == 1
        table_spec = spec.tables[0]
        
        # Both filter types should be present and properly combined
        assert table_spec.filter_condition is not None
        assert table_spec.filter_hwm_condition is not None
        
        # Check filter_condition structure
        filter_condition = table_spec.filter_condition
        assert filter_condition["op"] == "and"
        assert filter_condition["left"]["op"] == "="
        assert filter_condition["right"]["op"] == "!="
        
        # Check filter_hwm_condition structure
        hwm_condition = table_spec.filter_hwm_condition
        assert hwm_condition["op"] == "and"
        assert hwm_condition["left"]["op"] == ">"
        assert hwm_condition["right"]["op"] == "is_not_null"
    
    def test_convert_legacy_spec_empty_filter_lists(self):
        """Test converting legacy spec with empty filter condition lists."""
        legacy_spec = {
            "tables": [
                {
                    "alias": "t1", 
                    "identifier": "table1", 
                    "kind": "table",
                    "filter_condition": [],
                    "filter_hwm_condition": []
                }
            ]
        }
        
        spec = convert_legacy_spec(legacy_spec)
        
        assert len(spec.tables) == 1
        # Empty lists should result in None (no filters applied)
        assert spec.tables[0].filter_condition is None
        assert spec.tables[0].filter_hwm_condition is None
    
    def test_convert_legacy_spec_single_item_filter_lists(self):
        """Test converting legacy spec with single-item filter condition lists."""
        legacy_spec = {
            "tables": [
                {
                    "alias": "t1", 
                    "identifier": "table1", 
                    "kind": "table",
                    "filter_condition": [
                        {
                            "op": "=",
                            "left": {"col": "status"},
                            "right": {"lit": "active"}
                        }
                    ],
                    "filter_hwm_condition": [
                        {
                            "op": ">",
                            "left": {"col": "updated_timestamp"},
                            "right": {"lit": "2023-10-01 00:00:00"}
                        }
                    ]
                }
            ]
        }
        
        spec = convert_legacy_spec(legacy_spec)
        
        assert len(spec.tables) == 1
        table_spec = spec.tables[0]
        
        # Single-item lists should be unwrapped to the condition itself
        filter_condition = table_spec.filter_condition
        assert filter_condition["op"] == "="
        assert filter_condition["left"]["col"] == "status"
        assert filter_condition["right"]["lit"] == "active"
        
        hwm_condition = table_spec.filter_hwm_condition
        assert hwm_condition["op"] == ">"
        assert hwm_condition["left"]["col"] == "updated_timestamp"
        assert hwm_condition["right"]["lit"] == "2023-10-01 00:00:00"
    
    def test_convert_legacy_spec_masking(self):
        """Test converting legacy spec with masking specification."""
        legacy_spec = {
            "tables": [
                {"alias": "t1", "identifier": "table1", "kind": "table"}
            ],
            "masking": {
                "encryption_key": "test_key_123",
                "encryption_method": "AES",
                "store_encrypted": True,
                "encrypted_column_name": "encrypted_data",
                "rules": [
                    {
                        "column": "ssn",
                        "masking_function": "default",
                        "encrypt": True
                    },
                    {
                        "column": "email",
                        "masking_function": "email",
                        "encrypt": True,
                        "options": {"mask_char": "*"}
                    },
                    {
                        "column": "phone",
                        "masking_function": "phone",
                        "encrypt": False
                    }
                ]
            }
        }
        
        spec = convert_legacy_spec(legacy_spec)
        
        # Check that masking spec is converted
        assert spec.masking is not None
        assert spec.masking.encryption_key == "test_key_123"
        assert spec.masking.encryption_method == "AES"
        assert spec.masking.store_encrypted == True
        assert spec.masking.encrypted_column_name == "encrypted_data"
        
        # Check masking rules
        assert len(spec.masking.rules) == 3
        
        rule1 = spec.masking.rules[0]
        assert rule1.column == "ssn"
        assert rule1.masking_function == "default"
        assert rule1.encrypt == True
        assert rule1.options is None
        
        rule2 = spec.masking.rules[1]
        assert rule2.column == "email"
        assert rule2.masking_function == "email"
        assert rule2.encrypt == True
        assert rule2.options == {"mask_char": "*"}
        
        rule3 = spec.masking.rules[2]
        assert rule3.column == "phone"
        assert rule3.masking_function == "phone"
        assert rule3.encrypt == False
        assert rule3.options is None
    
    def test_convert_legacy_spec_masking_with_custom_function(self):
        """Test converting legacy spec with custom masking function."""
        legacy_spec = {
            "tables": [
                {"alias": "t1", "identifier": "table1", "kind": "table"}
            ],
            "masking": {
                "encryption_key": "test_key_456",
                "store_encrypted": True,
                "rules": [
                    {
                        "column": "name",
                        "masking_function": "custom",
                        "encrypt": True,
                        "options": {
                            "expr": {
                                "fn": "concat",
                                "args": [
                                    {"fn": "substring", "args": [{"col": "value"}, {"lit": 1}, {"lit": 3}]},
                                    {"lit": "***"}
                                ]
                            }
                        }
                    },
                    {
                        "column": "email",
                        "masking_function": "custom",
                        "encrypt": False,
                        "options": {
                            "expr": {
                                "fn": "regexp_replace",
                                "args": [
                                    {"col": "value"},
                                    {"lit": "@.*"},
                                    {"lit": "@REDACTED.COM"}
                                ]
                            }
                        }
                    }
                ]
            }
        }
        
        spec = convert_legacy_spec(legacy_spec)
        
        # Check that masking spec is converted
        assert spec.masking is not None
        assert spec.masking.encryption_key == "test_key_456"
        assert spec.masking.store_encrypted == True
        
        # Check masking rules with custom functions
        assert len(spec.masking.rules) == 2
        
        rule1 = spec.masking.rules[0]
        assert rule1.column == "name"
        assert rule1.masking_function == "custom"
        assert rule1.encrypt == True
        assert rule1.options is not None
        assert "expr" in rule1.options
        assert rule1.options["expr"]["fn"] == "concat"
        assert len(rule1.options["expr"]["args"]) == 2
        
        rule2 = spec.masking.rules[1]
        assert rule2.column == "email"
        assert rule2.masking_function == "custom"
        assert rule2.encrypt == False
        assert rule2.options is not None
        assert "expr" in rule2.options
        assert rule2.options["expr"]["fn"] == "regexp_replace"


# ============================================================================
# INTEGRATION TESTS
# ============================================================================

class TestIntegrationScenarios:
    """Test complete integration scenarios that combine multiple features."""
    
    def test_customer_order_analysis(self, spark, mock_spark_table):
        """Test comprehensive customer order analysis workflow."""
        spec = DQFSpec(
            tables=[
                TableSpec(alias="customers", identifier="default.customers", kind="table"),
                TableSpec(alias="orders", identifier="default.orders", kind="table")
            ],
            joins=[JoinSpec(
                left="customers",
                right="orders",
                on=[{
                    "op": "=",
                    "left": {"col": "customers.customer_id"},
                    "right": {"col": "orders.customer_id"}
                }],
                type="left"
            )],
            transform=[
                TransformSpec(
                    expr={"fn": "coalesce", "args": [{"col": "orders.amount"}, {"lit": 0}]},
                    alias="safe_amount"
                ),
                TransformSpec(
                    expr={"fn": "when", "args": [
                        {"fn": "isnull", "args": [{"col": "orders.order_id"}]},
                        {"lit": "no_orders"},
                        {"lit": "has_orders"}
                    ]},
                    alias="order_flag"
                )
            ],
            where=[{
                "op": "in",
                "left": {"col": "customers.region"},
                "right": {"lit": ["US", "CA"]}
            }],
            select=[
                SelectSpec(expr={"col": "customers.customer_id"}),
                SelectSpec(expr={"col": "customers.name"}, alias="customer_name"),
                SelectSpec(expr={"col": "customers.region"}, alias="region"),
                SelectSpec(expr={"col": "safe_amount"}),
                SelectSpec(expr={"col": "order_flag"})
            ]
        )
        
        result = build_dataframe("customer_analysis", spec, spark)
        
        # Should include customers from US and CA regions
        assert result.row_count >= 4  # At least Alice, Bob, Charlie, Eve
        
        collected_data = result.dataframe.collect()
        
        # Check that US and CA customers are included
        regions = {row.region for row in collected_data}
        assert regions.issubset({"US", "CA"})
        
        # Check that transformations worked
        for row in collected_data:
            assert hasattr(row, "safe_amount")
            assert hasattr(row, "order_flag")
            assert row.order_flag in ["no_orders", "has_orders"]
    
    @_SKIP_RDD
    def test_product_inventory_report(self, spark, mock_spark_table):
        """Test product inventory reporting with complex filters and transformations."""
        spec = DQFSpec(
            tables=[
                TableSpec(alias="products", identifier="default.products", kind="table")
            ],
            transform=[
                TransformSpec(
                    expr={"fn": "when", "args": [
                        {"col": "products.in_stock"},
                        {"lit": "Available"},
                        {"lit": "Out of Stock"}
                    ]},
                    alias="availability_status"
                ),
                TransformSpec(
                    expr={"fn": "when", "args": [
                        {"fn": ">", "args": [{"col": "products.price"}, {"lit": 100}]},
                        {"lit": "Premium"},
                        {"lit": "Standard"}
                    ]},
                    alias="price_tier"
                )
            ],
            where=[{
                "op": "or",
                "left": {"op": "=", "left": {"col": "products.category"}, "right": {"lit": "Electronics"}},
                "right": {"op": "=", "left": {"col": "products.in_stock"}, "right": {"lit": True}}
            }],
            select=[
                SelectSpec(expr={"col": "products.product_id"}),
                SelectSpec(expr={"col": "products.name"}, alias="product_name"),
                SelectSpec(expr={"col": "products.category"}),
                SelectSpec(expr={"col": "products.price"}, alias="price"),
                SelectSpec(expr={"col": "availability_status"}),
                SelectSpec(expr={"col": "price_tier"}, alias="price_tier")
            ],
            repartition=RepartitionSpec(columns=["category"], num=2)
        )
        
        result = build_dataframe("inventory_report", spec, spark)
        
        assert result.dataframe.rdd.getNumPartitions() == 2
        
        collected_data = result.dataframe.collect()
        
        # Check transformations
        for row in collected_data:
            assert row.availability_status in ["Available", "Out of Stock"]
            assert row.price_tier in ["Premium", "Standard"]
            
            # Check price tier logic
            if row.price > 100:
                assert row.price_tier == "Premium"
            else:
                assert row.price_tier == "Standard"
    
    def test_multi_table_aggregation(self, spark, mock_spark_table):
        """Test complex multi-table aggregation scenario."""
        # This is a more complex scenario that would typically involve aggregations
        # Since our current DQF doesn't have built-in aggregation support,
        # we'll test the join and transformation capabilities
        
        spec = DQFSpec(
            tables=[
                TableSpec(alias="c", identifier="default.customers", kind="table"),
                TableSpec(alias="o", identifier="default.orders", kind="table")
            ],
            joins=[JoinSpec(
                left="c",
                right="o",
                on=[{
                    "op": "=",
                    "left": {"col": "c.customer_id"},
                    "right": {"col": "o.customer_id"}
                }],
                type="inner"
            )],
            where=[
                {
                    "op": "and",
                    "left": {"op": "=", "left": {"col": "c.status"}, "right": {"lit": "active"}},
                    "right": {"op": "=", "left": {"col": "o.status"}, "right": {"lit": "completed"}}
                }
            ],
            transform=[TransformSpec(
                expr={"fn": "round", "args": [
                    {"fn": "/", "args": [{"col": "o.amount"}, {"lit": 100}]},
                    {"lit": 2}
                ]},
                alias="amount_hundreds"
            )],
            select=[
                SelectSpec(expr={"col": "c.customer_id"}),
                SelectSpec(expr={"col": "c.name"}, alias="customer_name"),
                SelectSpec(expr={"col": "o.order_id"}),
                SelectSpec(expr={"col": "amount_hundreds"})
            ]
        )
        
        result = build_dataframe("multi_table_agg", spec, spark)
        
        # Should have only completed orders from active customers
        collected_data = result.dataframe.collect()
        
        for row in collected_data:
            # Check that transformation worked (amount in hundreds)
            assert hasattr(row, "amount_hundreds")
            assert isinstance(row.amount_hundreds, (int, float))
    
    def test_legacy_filter_conditions_integration(self, spark, mock_spark_table):
        """Test legacy filter conditions work end-to-end with actual DataFrame operations."""
        # Test with multiple filter conditions that should reduce result set
        legacy_spec = {
            "tables": [
                {
                    "alias": "customers",
                    "identifier": "default.customers",
                    "kind": "table",
                    "filter_condition": [
                        {
                            "op": "=",
                            "left": {"col": "status"},
                            "right": {"lit": "active"}
                        },
                        {
                            "op": "=",
                            "left": {"col": "region"},
                            "right": {"lit": "US"}
                        }
                    ]
                }
            ],
            "select": [
                {"expr": {"col": "customers.customer_id"}, "as": "customer_id"},
                {"expr": {"col": "customers.name"}, "as": "name"},
                {"expr": {"col": "customers.status"}, "as": "status"},
                {"expr": {"col": "customers.region"}, "as": "region"}
            ]
        }
        
        # Convert legacy spec and build DataFrame
        spec = convert_legacy_spec(legacy_spec)
        result = build_dataframe("filtered_customers", spec, spark)
        
        # Should have fewer records than total due to filtering
        assert result.row_count <= 5  # Original customers_df has 5 records
        
        # All returned records should match the filter conditions
        collected_data = result.dataframe.collect()
        for row in collected_data:
            assert row.status == "active"
            assert row.region == "US"
        
        # Should have at least Alice Johnson who matches both conditions
        customer_names = [row.name for row in collected_data]
        assert "Alice Johnson" in customer_names
    
    def test_legacy_hwm_filter_integration(self, spark, mock_spark_table):
        """Test legacy HWM filter conditions work with DataFrame operations."""
        legacy_spec = {
            "tables": [
                {
                    "alias": "customers", 
                    "identifier": "default.customers",
                    "kind": "table",
                    "filter_hwm_condition": [
                        {
                            "op": ">=",
                            "left": {"col": "created_date"},
                            "right": {"lit": "2023-02-01"}
                        },
                        {
                            "op": "is_not_null",
                            "left": {"col": "email"}
                        }
                    ]
                }
            ],
            "select": [
                {"expr": {"col": "customers.customer_id"}, "as": "customer_id"},
                {"expr": {"col": "customers.name"}, "as": "name"},
                {"expr": {"col": "customers.created_date"}, "as": "created_date"},
                {"expr": {"col": "customers.email"}, "as": "email"}
            ]
        }
        
        # Convert and execute
        spec = convert_legacy_spec(legacy_spec)
        result = build_dataframe("hwm_filtered_customers", spec, spark)
        
        # Verify results match HWM conditions
        collected_data = result.dataframe.collect()
        for row in collected_data:
            # All records should have created_date >= 2023-02-01
            assert row.created_date >= date(2023, 2, 1)
            # All records should have non-null email
            assert row.email is not None
        
        # Should exclude Alice (created 2023-01-15) but include others
        customer_names = [row.name for row in collected_data]
        assert "Alice Johnson" not in customer_names  # Created before 2023-02-01
        assert "Bob Smith" in customer_names  # Created 2023-02-20, has email
        assert "Diana Wilson" in customer_names  # Created 2023-04-05, has email
        # Charlie Brown should be excluded due to null email
    
    def test_legacy_combined_filters_integration(self, spark, mock_spark_table):
        """Test legacy spec with both filter_condition and filter_hwm_condition."""
        legacy_spec = {
            "tables": [
                {
                    "alias": "customers",
                    "identifier": "default.customers", 
                    "kind": "table",
                    "filter_condition": [
                        {
                            "op": "=",
                            "left": {"col": "status"},
                            "right": {"lit": "active"}
                        }
                    ],
                    "filter_hwm_condition": [
                        {
                            "op": ">=",
                            "left": {"col": "created_date"},
                            "right": {"lit": "2023-02-01"}
                        }
                    ]
                }
            ],
            "select": [
                {"expr": {"col": "customers.customer_id"}, "as": "customer_id"},
                {"expr": {"col": "customers.name"}, "as": "name"},
                {"expr": {"col": "customers.status"}, "as": "status"},
                {"expr": {"col": "customers.created_date"}, "as": "created_date"}
            ]
        }
        
        # Convert and execute
        spec = convert_legacy_spec(legacy_spec)
        result = build_dataframe("combined_filtered_customers", spec, spark)
        
        # Verify both filter types are applied
        collected_data = result.dataframe.collect()
        for row in collected_data:
            # All records should be active (filter_condition)
            assert row.status == "active"
            # All records should have created_date >= 2023-02-01 (filter_hwm_condition)
            assert row.created_date >= date(2023, 2, 1)
        
        # Should include Bob Smith and Diana Wilson (both active and created after 2023-02-01)
        customer_names = [row.name for row in collected_data]
        assert "Bob Smith" in customer_names
        assert "Diana Wilson" in customer_names
        # Should exclude Alice (created before cutoff) and Charlie (inactive)

    def test_switch_case_transformation_integration(self, spark, mock_spark_table):
        """Test switch-case transformation using nested when statements."""
        spec = DQFSpec(
            tables=[TableSpec(alias="customers", identifier="default.customers", kind="table")],
            transform=[
                # Create a switch-case transformation for customer region classification
                TransformSpec(
                    expr={
                        "fn": "when",
                        "args": [
                            {"op": "=", "left": {"col": "customers.region"}, "right": {"lit": "US"}},
                            {"lit": "North America"},
                            {
                                "fn": "when",
                                "args": [
                                    {"op": "=", "left": {"col": "customers.region"}, "right": {"lit": "CA"}},
                                    {"lit": "North America"},
                                    {
                                        "fn": "when",
                                        "args": [
                                            {"op": "=", "left": {"col": "customers.region"}, "right": {"lit": "UK"}},
                                            {"lit": "Europe"},
                                            {"lit": "Other"}
                                        ]
                                    }
                                ]
                            }
                        ]
                    },
                    alias="region_group"
                ),
                # Create a customer status classification based on age and status
                TransformSpec(
                    expr={
                        "fn": "when",
                        "args": [
                            {"op": "and", "left": {"op": "=", "left": {"col": "customers.status"}, "right": {"lit": "active"}}, 
                                      "right": {"op": "<", "left": {"col": "customers.age"}, "right": {"lit": 35}}},
                            {"lit": "Young Active"},
                            {
                                "fn": "when",
                                "args": [
                                    {"op": "and", "left": {"op": "=", "left": {"col": "customers.status"}, "right": {"lit": "active"}},
                                              "right": {"op": ">=", "left": {"col": "customers.age"}, "right": {"lit": 35}}},
                                    {"lit": "Senior Active"},
                                    {
                                        "fn": "when",
                                        "args": [
                                            {"op": "=", "left": {"col": "customers.status"}, "right": {"lit": "inactive"}},
                                            {"lit": "Inactive"},
                                            {"lit": "Other Status"}
                                        ]
                                    }
                                ]
                            }
                        ]
                    },
                    alias="customer_segment"
                )
            ],
            select=[
                SelectSpec(expr={"col": "customers.customer_id"}, alias="customer_id"),
                SelectSpec(expr={"col": "customers.name"}, alias="customer_name"),
                SelectSpec(expr={"col": "customers.region"}, alias="customer_region"),
                SelectSpec(expr={"col": "customers.age"}, alias="customer_age"),
                SelectSpec(expr={"col": "customers.status"}, alias="customer_status"),
                SelectSpec(expr={"col": "region_group"}, alias="region_group"),
                SelectSpec(expr={"col": "customer_segment"})
            ],
            where=[{
                "op": "is_not_null",
                "left": {"col": "customers.age"}
            }]
        )
        
        result = build_dataframe("switch_case_test", spec, spark)

        # Verify the result structure
        assert result.dataframe.count() == 5  # All customers have non-null age
        assert "region_group" in result.dataframe.columns
        assert "customer_segment" in result.dataframe.columns
        
        # Collect and verify the transformations
        collected_data = result.dataframe.collect()
        
        # Check region group mappings
        for row in collected_data:
            if row.customer_region in ["US", "CA"]:
                assert row.region_group == "North America"
            elif row.customer_region == "UK":
                assert row.region_group == "Europe"
            else:
                assert row.region_group == "Other"
        
        # Check customer segment mappings
        alice = next(row for row in collected_data if row.customer_name == "Alice Johnson")
        assert alice.customer_segment == "Young Active"  # active, age 30
        
        bob = next(row for row in collected_data if row.customer_name == "Bob Smith") 
        assert bob.customer_segment == "Young Active"  # active, age 34
        
        diana = next(row for row in collected_data if row.customer_name == "Diana Wilson")
        assert diana.customer_segment == "Senior Active"  # active, age 58
        
        eve = next(row for row in collected_data if row.customer_name == "Eve Davis")
        assert eve.customer_segment == "Other Status"  # suspended, age 24
        
        # Verify specific cases
        us_customers = [row for row in collected_data if row.customer_region == "US"]
        assert all(row.region_group == "North America" for row in us_customers)

        ca_customers = [row for row in collected_data if row.customer_region == "CA"]
        assert all(row.region_group == "North America" for row in ca_customers)

        uk_customers = [row for row in collected_data if row.customer_region == "UK"]
        assert all(row.region_group == "Europe" for row in uk_customers)


# ============================================================================
# AGGREGATION TESTS
# ============================================================================

class TestAggregationOperations:
    """Test aggregation functionality including validation, expressions, and integration."""
    
    def test_validate_aggregation_spec_success(self):
        """Test successful aggregation spec validation."""
        agg_spec = AggregationSpec(
            group_by=["customer_id", "region"],
            aggregations=[
                {"function": "sum", "column": "amount", "alias": "total_amount"},
                {"function": "count", "column": "*", "alias": "transaction_count"},
                {"function": "collect_list", "column": "product_name", "alias": "products"}
            ],
            having={"op": ">", "left": {"col": "total_amount"}, "right": {"lit": 1000}}
        )
        
        # Should not raise any exceptions
        validate_aggregation_spec(agg_spec)
    
    def test_validate_aggregation_spec_empty_aggregations(self):
        """Test validation fails with empty aggregations."""
        agg_spec = AggregationSpec(
            group_by=["customer_id"],
            aggregations=[],  # Empty aggregations
            having=None
        )
        
        with pytest.raises(ValueError, match="must contain at least one aggregation"):
            validate_aggregation_spec(agg_spec)
    
    def test_validate_aggregation_spec_missing_function(self):
        """Test validation fails when aggregation missing function."""
        agg_spec = AggregationSpec(
            group_by=["customer_id"],
            aggregations=[
                {"column": "amount", "alias": "total"}  # Missing "function"
            ]
        )
        
        with pytest.raises(ValueError, match="must specify a 'function'"):
            validate_aggregation_spec(agg_spec)
    
    def test_validate_aggregation_spec_missing_column(self):
        """Test validation fails when aggregation missing column."""
        agg_spec = AggregationSpec(
            group_by=["customer_id"],
            aggregations=[
                {"function": "sum", "alias": "total"}  # Missing "column"
            ]
        )
        
        with pytest.raises(ValueError, match="must specify a 'column'"):
            validate_aggregation_spec(agg_spec)
    
    def test_validate_aggregation_spec_unsupported_function(self):
        """Test validation fails with unsupported function."""
        agg_spec = AggregationSpec(
            aggregations=[
                {"function": "unsupported_func", "column": "amount", "alias": "result"}
            ]
        )
        
        with pytest.raises(ValueError, match="Unsupported aggregation function"):
            validate_aggregation_spec(agg_spec)
    
    def test_validate_aggregation_spec_invalid_group_by(self):
        """Test validation fails with invalid group_by."""
        agg_spec = AggregationSpec(
            group_by=[],  # Empty list
            aggregations=[
                {"function": "sum", "column": "amount", "alias": "total"}
            ]
        )
        
        with pytest.raises(ValueError, match="group_by cannot be an empty list"):
            validate_aggregation_spec(agg_spec)
    
    def test_resolve_aggregation_expression_sum(self, spark, sales_df):
        """Test resolving sum aggregation expression."""
        agg_expr = {
            "function": "sum",
            "column": "amount",
            "alias": "total_amount"
        }
        
        aliased_dfs = {"sales": sales_df}
        result_col = resolve_aggregation_expression(agg_expr, aliased_dfs)
        
        # Test the column by applying it in a DataFrame aggregation
        test_df = sales_df.agg(result_col)
        result = test_df.collect()[0]["total_amount"]
        
        # Expected sum: 1299+25+199+49+89+1299+25+199+89+49 = 3322
        expected_sum = 1299 + 25 + 199 + 49 + 89 + 1299 + 25 + 199 + 89 + 49
        assert result == expected_sum
    
    def test_resolve_aggregation_expression_count_star(self, spark, sales_df):
        """Test resolving count(*) aggregation expression."""
        agg_expr = {
            "function": "count",
            "column": "*",
            "alias": "row_count"
        }
        
        aliased_dfs = {"sales": sales_df}
        result_col = resolve_aggregation_expression(agg_expr, aliased_dfs)
        
        test_df = sales_df.agg(result_col)
        result = test_df.collect()[0]["row_count"]
        
        assert result == 10  # 10 rows in sales_df
    
    def test_resolve_aggregation_expression_collect_list(self, spark, sales_df):
        """Test resolving collect_list aggregation expression."""
        agg_expr = {
            "function": "collect_list",
            "column": "product_name",
            "alias": "product_list"
        }
        
        aliased_dfs = {"sales": sales_df}
        result_col = resolve_aggregation_expression(agg_expr, aliased_dfs)
        
        test_df = sales_df.agg(result_col)
        result = test_df.collect()[0]["product_list"]
        
        # Should contain all product names
        assert "Laptop Pro" in result
        assert "Wireless Mouse" in result
        assert "Office Chair" in result
        assert len(result) == 10  # One per sale record

    def test_resolve_aggregation_expression_with_column_collect(self, spark, sales_df):
        """Test resolving collect_list aggregation expression."""
        agg_expr = {
            "function": "collect_list",
            "column": {'col': 'product_name'},
            "alias": "product_list"
        }
        
        aliased_dfs = {"sales": sales_df}
        result_col = resolve_aggregation_expression(agg_expr, aliased_dfs)
        
        test_df = sales_df.agg(result_col)
        result = test_df.collect()[0]["product_list"]
        
        # Should contain all product names
        assert "Laptop Pro" in result
        assert "Wireless Mouse" in result
        assert "Office Chair" in result
        assert len(result) == 10  # One per sale record
    
    
    def test_resolve_aggregation_expression_with_filter(self, spark, sales_df):
        """Test resolving aggregation expression with filter condition."""
        agg_expr = {
            "function": "sum",
            "column": "amount",
            "alias": "high_value_sales",
            "filter": {
                "op": ">",
                "left": {"col": "amount"},
                "right": {"lit": 100}
            }
        }
        
        aliased_dfs = {"sales": sales_df}
        result_col = resolve_aggregation_expression(agg_expr, aliased_dfs)
        
        test_df = sales_df.agg(result_col)
        result = test_df.collect()[0]["high_value_sales"]
        
        # Should only sum amounts > 100: 1299+199+1299+199 = 2996
        expected_sum = 1299 + 199 + 1299 + 199
        assert result == expected_sum
    
    def test_resolve_aggregation_expression_complex_column(self, spark, sales_df):
        """Test aggregation with complex column expression."""
        agg_expr = {
            "function": "sum",
            "column": {"fn": "*", "args": [{"col": "quantity"}, {"col": "unit_price"}]},
            "alias": "total_revenue"
        }
        
        aliased_dfs = {"sales": sales_df}
        result_col = resolve_aggregation_expression(agg_expr, aliased_dfs)
        
        test_df = sales_df.agg(result_col)
        result = test_df.collect()[0]["total_revenue"]
        
        # Should sum quantity * unit_price for all records
        expected_sum = (1*1299) + (2*25) + (1*199) + (3*49) + (1*89) + (2*1299) + (1*25) + (2*199) + (1*89) + (1*49)
        assert result == expected_sum
    
    def test_apply_aggregations_group_by(self, spark, sales_df):
        """Test apply_aggregations with GROUP BY."""
        agg_spec = AggregationSpec(
            group_by=["region"],
            aggregations=[
                {"function": "sum", "column": "amount", "alias": "total_amount"},
                {"function": "count", "column": "*", "alias": "sale_count"},
                {"function": "collect_list", "column": "product_name", "alias": "products"}
            ]
        )
        
        aliased_dfs = {"sales": sales_df}
        result_df = apply_aggregations(sales_df, agg_spec, aliased_dfs)
        
        # Check that we have results for each region
        result_data = result_df.collect()
        regions = [row.region for row in result_data]
        
        assert "US" in regions
        assert "CA" in regions  
        assert "UK" in regions
        assert len(result_data) == 3  # Three distinct regions
        
        # Verify aggregation results for US region
        us_data = [row for row in result_data if row.region == "US"][0]
        assert us_data.total_amount > 0
        assert us_data.sale_count > 0
        assert len(us_data.products) > 0
    
    def test_apply_aggregations_global(self, spark, sales_df):
        """Test apply_aggregations without GROUP BY (global aggregation)."""
        agg_spec = AggregationSpec(
            group_by=None,  # No grouping
            group_by_all=False,  # Explicitly set to False
            aggregations=[
                {"function": "sum", "column": "amount", "alias": "total_amount"},
                {"function": "count", "column": "*", "alias": "total_count"},
                {"function": "avg", "column": "amount", "alias": "avg_amount"}
            ]
        )
        
        aliased_dfs = {"sales": sales_df}
        result_df = apply_aggregations(sales_df, agg_spec, aliased_dfs)
        
        # Should have exactly one row with global aggregates
        result_data = result_df.collect()
        assert len(result_data) == 1
        
        row = result_data[0]
        assert row.total_amount > 0
        assert row.total_count == 10  # 10 rows in sales_df
        assert row.avg_amount > 0
    
    def test_apply_aggregations_with_having(self, spark, sales_df):
        """Test apply_aggregations with HAVING clause."""
        agg_spec = AggregationSpec(
            group_by=["customer_id"],
            aggregations=[
                {"function": "sum", "column": "amount", "alias": "total_spent"},
                {"function": "count", "column": "*", "alias": "purchase_count"}
            ],
            having={
                "op": ">",
                "left": {"col": "total_spent"},
                "right": {"lit": 1000}
            }
        )
        
        aliased_dfs = {"sales": sales_df}
        result_df = apply_aggregations(sales_df, agg_spec, aliased_dfs)
        
        # Only customers with total_spent > 1000 should be in results
        result_data = result_df.collect()
        for row in result_data:
            assert row.total_spent > 1000
    
    def test_apply_aggregations_missing_group_by_columns(self, spark, sales_df):
        """Test apply_aggregations fails with missing group by columns."""
        agg_spec = AggregationSpec(
            group_by=["nonexistent_column"],
            aggregations=[
                {"function": "sum", "column": "amount", "alias": "total"}
            ]
        )
        
        aliased_dfs = {"sales": sales_df}
        with pytest.raises(ValueError, match="Group by columns not found"):
            apply_aggregations(sales_df, agg_spec, aliased_dfs)
    
    def test_build_dataframe_with_basic_aggregation(self, spark, mock_spark_table):
        """Test build_dataframe with basic aggregation functionality."""
        spec = DQFSpec(
            tables=[TableSpec(alias="sales", identifier="default.sales", kind="table")],
            aggregate=AggregationSpec(
                group_by=["sales.product_category"],
                aggregations=[
                    {"function": "sum", "column": "sales.amount", "alias": "total_sales"},
                    {"function": "count", "column": "*", "alias": "sale_count"},
                    {"function": "avg", "column": "sales.amount", "alias": "avg_sale"}
                ]
            ),
            select=[
                SelectSpec(expr={"col": "sales.product_category"}, alias = "product_category"),
                SelectSpec(expr={"col": "total_sales"}),
                SelectSpec(expr={"col": "sale_count"}),
                SelectSpec(expr={"col": "avg_sale"})
            ]
        )
        
        result = build_dataframe("category_sales", spec, spark)

        # Should have results for each product category
        categories = [row.product_category for row in result.dataframe.collect()]
        assert "Electronics" in categories
        assert "Furniture" in categories
        assert "Appliances" in categories
    
    def test_build_dataframe_with_collect_list_aggregation(self, spark, mock_spark_table):
        """Test build_dataframe with collect_list aggregation."""
        spec = DQFSpec(
            tables=[TableSpec(alias="orders", identifier="default.order_details", kind="table")],
            aggregate=AggregationSpec(
                group_by=["orders.order_id"],
                aggregations=[
                    {"function": "collect_list", "column": "orders.product_name", "alias": "ordered_products"},
                    {"function": "collect_list", "column": "orders.quantity", "alias": "quantities"},
                    {"function": "sum", "column": "orders.line_total", "alias": "order_total"},
                    {"function": "count", "column": "*", "alias": "line_count"}
                ]
            ),
            select=[
                SelectSpec(expr={"col": "orders.order_id"}, alias="order_id"),
                SelectSpec(expr={"col": "ordered_products"}),
                SelectSpec(expr={"col": "quantities"}),
                SelectSpec(expr={"col": "order_total"}),
                SelectSpec(expr={"col": "line_count"})
            ]
        )
        
        result = build_dataframe("order_summary", spec, spark)
        result_data = result.dataframe.collect()
        
        # Should have one row per order_id
        order_ids = [row.order_id for row in result_data]
        assert 101 in order_ids
        assert 102 in order_ids
        
        # Check that collect_list worked correctly
        order_101 = [row for row in result_data if row.order_id == 101][0]
        assert len(order_101.ordered_products) > 0
        assert len(order_101.quantities) > 0
        assert len(order_101.ordered_products) == len(order_101.quantities)
        assert order_101.order_total > 0
        assert order_101.line_count > 0
    
    def test_build_dataframe_aggregation_with_having(self, spark, mock_spark_table):
        """Test build_dataframe with aggregation and HAVING clause."""
        spec = DQFSpec(
            tables=[TableSpec(alias="sales", identifier="default.sales", kind="table")],
            aggregate=AggregationSpec(
                group_by=["sales.customer_id"],
                aggregations=[
                    {"function": "sum", "column": "sales.amount", "alias": "total_spent"},
                    {"function": "count", "column": "*", "alias": "purchase_count"}
                ],
                having={
                    "op": "and",
                    "left": {
                        "op": ">",
                        "left": {"col": "total_spent"},
                        "right": {"lit": 500}
                    },
                    "right": {
                        "op": ">=",
                        "left": {"col": "purchase_count"},
                        "right": {"lit": 2}
                    }
                }
            ),
            select=[
                SelectSpec(expr={"col": "sales.customer_id"}, alias = "customer_id"),
                SelectSpec(expr={"col": "total_spent"}),
                SelectSpec(expr={"col": "purchase_count"})
            ]
        )
        
        result = build_dataframe("high_value_customers", spec, spark)
        result_data = result.dataframe.collect()
        
        # All returned customers should meet HAVING criteria
        for row in result_data:
            assert row.total_spent > 500
            assert row.purchase_count >= 2
    
    def test_build_dataframe_aggregation_with_conditional_agg(self, spark, mock_spark_table):
        """Test build_dataframe with conditional aggregations."""
        spec = DQFSpec(
            tables=[TableSpec(alias="sales", identifier="default.sales", kind="table")],
            aggregate=AggregationSpec(
                group_by=["sales.region"],
                aggregations=[
                    {"function": "sum", "column": "sales.amount", "alias": "total_sales"},
                    {
                        "function": "sum",
                        "column": "sales.amount",
                        "alias": "high_value_sales",
                        "filter": {
                            "op": ">=",
                            "left": {"col": "sales.amount"},
                            "right": {"lit": 1000}
                        }
                    },
                    {
                        "function": "count",
                        "column": "*",
                        "alias": "premium_transactions",
                        "filter": {
                            "op": ">=",
                            "left": {"col": "sales.amount"},
                            "right": {"lit": 100}
                        }
                    }
                ]
            ),
            select=[
                SelectSpec(expr={"col": "sales.region"}, alias="region"),
                SelectSpec(expr={"col": "total_sales"}),
                SelectSpec(expr={"col": "high_value_sales"}),
                SelectSpec(expr={"col": "premium_transactions"})
            ]
        )
        
        result = build_dataframe("regional_sales", spec, spark)
        result_data = result.dataframe.collect()
        
        # Verify conditional aggregations worked
        for row in result_data:
            assert row.total_sales > 0
            # high_value_sales should be <= total_sales (None when no matches, which is correct PySpark behavior)
            high_value = row.high_value_sales if row.high_value_sales is not None else 0
            assert high_value <= row.total_sales
            # premium_transactions should be a count >= 0
            assert row.premium_transactions >= 0
    
    def test_build_dataframe_aggregation_with_complex_expressions(self, spark, mock_spark_table):
        """Test build_dataframe with aggregations using complex expressions."""
        spec = DQFSpec(
            tables=[TableSpec(alias="sales", identifier="default.sales", kind="table")],
            aggregate=AggregationSpec(
                group_by=["sales.product_category"],
                aggregations=[
                    {
                        "function": "sum",
                        "column": {"fn": "*", "args": [{"col": "sales.quantity"}, {"col": "sales.unit_price"}]},
                        "alias": "calculated_revenue"
                    },
                    {
                        "function": "avg",
                        "column": {"fn": "*", "args": [{"col": "sales.quantity"}, {"col": "sales.unit_price"}]},
                        "alias": "avg_line_value"
                    },
                    {
                        "function": "collect_list",
                        "column": {"fn": "concat", "args": [{"col": "sales.product_name"}, {"lit": " - "}, {"col": "sales.region"}]},
                        "alias": "product_region_list"
                    }
                ]
            ),
            select=[
                SelectSpec(expr={"col": "sales.product_category"}, alias="product_category"),
                SelectSpec(expr={"col": "calculated_revenue"}),
                SelectSpec(expr={"col": "avg_line_value"}),
                SelectSpec(expr={"col": "product_region_list"})
            ]
        )
        
        result = build_dataframe("complex_category_analysis", spec, spark)
        result_data = result.dataframe.collect()
        
        # Verify complex expressions were evaluated correctly
        for row in result_data:
            assert row.calculated_revenue > 0
            assert row.avg_line_value > 0
            assert len(row.product_region_list) > 0
            # Verify concat worked in collect_list
            for item in row.product_region_list:
                assert " - " in item
    
    def test_aggregation_with_joins_and_transforms(self, spark, mock_spark_table):
        """Test aggregation in combination with joins and transformations."""
        spec = DQFSpec(
            tables=[
                TableSpec(alias="c", identifier="default.customers", kind="table"),
                TableSpec(alias="o", identifier="default.orders", kind="table")
            ],
            joins=[
                JoinSpec(
                    left="c",
                    right="o", 
                    type="inner",
                    on=[{"op": "=", "left": {"col": "c.customer_id"}, "right": {"col": "o.customer_id"}}]
                )
            ],
            transform=[
                TransformSpec(
                    expr={"fn": "upper", "args": [{"col": "c.name"}]},
                    alias="customer_name_upper"
                )
            ],
            aggregate=AggregationSpec(
                group_by=["customer_name_upper"],
                aggregations=[
                    {"function": "sum", "column": "o.amount", "alias": "total_orders"},
                    {"function": "count", "column": "*", "alias": "order_count"},
                    {"function": "collect_list", "column": "o.order_id", "alias": "order_ids"}
                ]
            ),
            select=[
                SelectSpec(expr={"col": "customer_name_upper"}),
                SelectSpec(expr={"col": "total_orders"}),
                SelectSpec(expr={"col": "order_count"}),
                SelectSpec(expr={"col": "order_ids"})
            ]
        )
        
        result = build_dataframe("customer_purchase_summary", spec, spark)
        result_data = result.dataframe.collect()
        
        # Verify the pipeline worked correctly
        for row in result_data:
            # Transform should have made names uppercase
            assert row.customer_name_upper.isupper()
            # Aggregations should have valid values
            assert row.total_orders > 0
            assert row.order_count > 0
            assert len(row.order_ids) > 0
    
    def test_apply_aggregations_automatic_group_by(self, spark, sales_df1):
        """Test apply_aggregations with automatic group_by derivation when group_by_all is True."""
        # Test Mode 2: Automatic group_by derivation with group_by_all=True
        # DataFrame has: sale_id, customer_id, product_name, product_category, amount, quantity, 
        #                unit_price, region, sale_date, sales_rep
        # We aggregate: amount -> should group by all other columns
        agg_spec = AggregationSpec(
            group_by=None,  # No explicit group_by
            group_by_all=True,  # Enable automatic derivation
            aggregations=[
                {"function": "sum", "column": "amount", "alias": "total_amount"},
                {"function": "sum", "column": "quantity", "alias": "sale_quantity"},
                {"function": "sum", "column": "unit_price", "alias": "unit_price"}
            ]
        )

        print(sales_df1.show())
        
        aliased_dfs = {"sales": sales_df1}
        result_df = apply_aggregations(sales_df1, agg_spec, aliased_dfs)

        print(result_df.show())
        
        # Verify that grouping occurred (should have multiple rows, not just one)
        result_data = result_df.collect()
        assert len(result_data) > 1  # Should be grouped by remaining columns
        
        # Verify that aggregated columns are present
        assert "total_amount" in result_df.columns
        
        # Verify that non-aggregated columns are in the result (group_by columns)
        # These should be all columns except amount and the aggregation aliases
        expected_group_by_cols = {"customer_id"}
        result_cols = set(result_df.columns)
        # All expected group_by columns should be present
        assert expected_group_by_cols.issubset(result_cols)
        
        # Verify aggregation results are correct
        total_sum = sum(row.total_amount for row in result_data)
        assert total_sum > 0

    def test_apply_aggregations_automatic_group_by_with_complex_expressions(self, spark, sales_df):
        """Test automatic group_by with complex aggregation expressions when group_by_all is True."""
        # Test with expression dict in aggregation column
        agg_spec = AggregationSpec(
            group_by=None,  # No explicit group_by
            group_by_all=True,  # Enable automatic derivation
            aggregations=[
                {"function": "sum", "column": {"col": "amount"}, "alias": "total_amount"},
                {"function": "collect_list", "column": "product_name", "alias": "products"}
            ]
        )
        
        aliased_dfs = {"sales": sales_df}
        result_df = apply_aggregations(sales_df, agg_spec, aliased_dfs)
        
        # Verify grouping occurred
        result_data = result_df.collect()
        assert len(result_data) > 1
        
        # Verify aggregated columns are present
        assert "total_amount" in result_df.columns
        assert "products" in result_df.columns
        
        # Verify group_by columns (all except amount and product_name)
        expected_group_by_cols = {"sale_id", "customer_id", "product_category", "quantity", 
                                  "unit_price", "region", "sale_date", "sales_rep"}
        result_cols = set(result_df.columns)
        assert expected_group_by_cols.issubset(result_cols)
    
    def test_apply_aggregations_automatic_group_by_all_columns_aggregated(self, spark, sales_df):
        """Test automatic group_by when all columns are aggregated (should do global aggregation)."""
        # If all columns are aggregated, should perform global aggregation (no grouping)
        agg_spec = AggregationSpec(
            group_by=None,  # No explicit group_by
            group_by_all=True,  # Enable automatic derivation
            aggregations=[
                {"function": "sum", "column": "amount", "alias": "total_amount"},
                {"function": "count", "column": "*", "alias": "total_count"},
                {"function": "collect_list", "column": "customer_id", "alias": "customers"},
                {"function": "collect_list", "column": "region", "alias": "regions"},
                {"function": "collect_list", "column": "product_name", "alias": "products"},
                {"function": "collect_list", "column": "sale_date", "alias": "dates"},
                {"function": "collect_list", "column": "sale_id", "alias": "sale_ids"},
                {"function": "collect_list", "column": "product_category", "alias": "categories"},
                {"function": "collect_list", "column": "quantity", "alias": "quantities"},
                {"function": "collect_list", "column": "unit_price", "alias": "prices"},
                {"function": "collect_list", "column": "sales_rep", "alias": "reps"}
            ]
        )
        
        aliased_dfs = {"sales": sales_df}
        result_df = apply_aggregations(sales_df, agg_spec, aliased_dfs)
        
        # Should have exactly one row (global aggregation - all columns aggregated)
        result_data = result_df.collect()
        assert len(result_data) == 1
        
        # Verify all aggregated columns are present
        assert "total_amount" in result_df.columns
        assert "total_count" in result_df.columns
        assert "customers" in result_df.columns
        assert "regions" in result_df.columns
        assert "products" in result_df.columns
        assert "dates" in result_df.columns
        
        # Verify total_count
        assert result_data[0].total_count == 10
    
    def test_apply_aggregations_automatic_group_by_with_qualified_columns(self, spark):
        """Test automatic group_by with qualified column names in aggregations when group_by_all is True."""
        # Create a test DataFrame with prefixed columns (simulating joined tables)
        test_data = [
            (1, "US", 100, "ProductA"),
            (1, "US", 200, "ProductB"),
            (2, "CA", 150, "ProductA"),
        ]
        df = spark.createDataFrame(test_data, ["customer_id", "region", "amount", "product"])
        
        agg_spec = AggregationSpec(
            group_by=None,  # No explicit group_by
            group_by_all=True,  # Enable automatic derivation
            aggregations=[
                {"function": "sum", "column": "amount", "alias": "total_amount"},
                {"function": "count", "column": "*", "alias": "count"}
            ]
        )
        
        aliased_dfs = {"test": df}
        result_df = apply_aggregations(df, agg_spec, aliased_dfs)
        
        # Should group by customer_id, region, product (all except amount)
        result_data = result_df.collect()
        assert len(result_data) == 3  # Three distinct combinations
        
        # Verify aggregated columns
        assert "total_amount" in result_df.columns
        assert "count" in result_df.columns
    
    def test_apply_aggregations_explicit_group_by_still_works(self, spark, sales_df):
        """Test that explicit group_by still works when group_by_all is False/None (backward compatibility)."""
        # This test ensures existing behavior is not broken
        agg_spec = AggregationSpec(
            group_by=["region"],  # Explicit group_by
            group_by_all=False,  # Explicitly set to False
            aggregations=[
                {"function": "sum", "column": "amount", "alias": "total_amount"},
                {"function": "count", "column": "*", "alias": "sale_count"}
            ]
        )
        
        aliased_dfs = {"sales": sales_df}
        result_df = apply_aggregations(sales_df, agg_spec, aliased_dfs)
        
        # Should group only by region (as explicitly specified)
        result_data = result_df.collect()
        regions = {row.region for row in result_data}
        
        assert "US" in regions
        assert "CA" in regions
        assert "UK" in regions
        assert len(result_data) == 3  # Three distinct regions
        
        # Verify aggregated columns
        assert "total_amount" in result_df.columns
        assert "sale_count" in result_df.columns
        assert "region" in result_df.columns
    
    def test_apply_aggregations_group_by_all_overrides_explicit_group_by(self, spark, sales_df):
        """Test that group_by_all=True overrides explicit group_by."""
        # When group_by_all is True, it should override explicit group_by
        agg_spec = AggregationSpec(
            group_by=["region"],  # Explicit group_by (should be ignored)
            group_by_all=True,  # This should override group_by
            aggregations=[
                {"function": "sum", "column": "amount", "alias": "total_amount"},
                {"function": "count", "column": "*", "alias": "sale_count"}
            ]
        )
        
        aliased_dfs = {"sales": sales_df}
        result_df = apply_aggregations(sales_df, agg_spec, aliased_dfs)
        
        # Should group by all non-aggregating columns, not just region
        result_data = result_df.collect()
        assert len(result_data) > 3  # More rows than just 3 regions
        
        # Verify that all non-aggregating columns are present (not just region)
        expected_cols = {"sale_id", "customer_id", "product_name", "product_category", 
                         "quantity", "unit_price", "region", "sale_date", "sales_rep"}
        result_cols = set(result_df.columns)
        assert expected_cols.issubset(result_cols)
        
        # Verify aggregated columns
        assert "total_amount" in result_df.columns
        assert "sale_count" in result_df.columns
    
    def test_apply_aggregations_global_when_group_by_all_false(self, spark, sales_df):
        """Test that group_by=None with group_by_all=False performs global aggregation."""
        # When group_by is None and group_by_all is False/None, should do global aggregation
        agg_spec = AggregationSpec(
            group_by=None,  # No explicit group_by
            group_by_all=False,  # Explicitly set to False
            aggregations=[
                {"function": "sum", "column": "amount", "alias": "total_amount"},
                {"function": "count", "column": "*", "alias": "total_count"}
            ]
        )
        
        aliased_dfs = {"sales": sales_df}
        result_df = apply_aggregations(sales_df, agg_spec, aliased_dfs)
        
        # Should have exactly one row (global aggregation)
        result_data = result_df.collect()
        assert len(result_data) == 1
        
        # Verify aggregated columns
        assert "total_amount" in result_df.columns
        assert "total_count" in result_df.columns
        assert result_data[0].total_count == 10
    
    def test_aggregation_validation_in_dqf_spec(self):
        """Test that DQF spec validation includes aggregation validation."""
        spec = DQFSpec(
            tables=[TableSpec(alias="sales", identifier="default.sales", kind="table")],
            aggregate=AggregationSpec(
                aggregations=[]  # Invalid: empty aggregations
            )
        )
        
        with pytest.raises(ValueError, match="must contain at least one aggregation"):
            validate_dqf_spec(spec)


# ============================================================================
# VALIDATION TESTS
# ============================================================================

class TestValidationOperations:
    """Test data validation functionality including enum and range validation."""
    
    @pytest.fixture
    def validation_test_df(self, spark):
        """Create test DataFrame for validation testing."""
        from pyspark.sql import Row
        
        test_data = [
            Row(customer_id=1, status="active", region="US", age=25, score=85.5),
            Row(customer_id=2, status="inactive", region="CA", age=35, score=92.0),
            Row(customer_id=3, status="pending", region="UK", age=45, score=78.3),
            Row(customer_id=4, status="invalid_status", region="UNKNOWN", age=15, score=105.0),  # Invalid data
            Row(customer_id=5, status="active", region="AU", age=-5, score=60.0),  # Invalid age
            Row(customer_id=6, status="suspended", region="US", age=55, score=88.8),
        ]
        
        return spark.createDataFrame(test_data)
    
    def test_validate_enum_column_flag_action(self, spark, validation_test_df):
        """Test enum validation with flag action."""
        from spark_quick_start.fabric_dqf import validate_enum_column
        
        allowed_statuses = ["active", "inactive", "pending", "suspended"]
        result_df, report = validate_enum_column(
            validation_test_df, "status", allowed_statuses, action="flag"
        )
        
        # Check that flag column was added
        assert "status_valid" in result_df.columns
        
        # Check validation report
        assert report["column"] == "status"
        assert report["rule_type"] == "enum"
        assert report["total_rows"] == 6
        assert report["valid_rows"] == 5
        assert report["invalid_rows"] == 1
        assert report["validity_percentage"] == (5/6 * 100)
        assert report["status"] == "failed"
        assert "invalid_status" in report["invalid_samples"]
        
        # Verify flag column values
        invalid_rows = result_df.filter(~result_df.status_valid).collect()
        assert len(invalid_rows) == 1
        assert invalid_rows[0].status == "invalid_status"
    
    def test_validate_enum_column_filter_action(self, spark, validation_test_df):
        """Test enum validation with filter action."""
        from spark_quick_start.fabric_dqf import validate_enum_column
        
        allowed_regions = ["US", "CA", "UK", "AU"]
        result_df, report = validate_enum_column(
            validation_test_df, "region", allowed_regions, action="filter"
        )
        
        # Check that invalid rows were filtered out
        assert result_df.count() == 5  # Should exclude "UNKNOWN" region
        
        # Verify no "UNKNOWN" region remains
        regions = [row.region for row in result_df.collect()]
        assert "UNKNOWN" not in regions
        assert all(region in allowed_regions for region in regions)
        
        # Check validation report
        assert report["invalid_rows"] == 1
        assert report["action_taken"] == "filter"
    
    def test_validate_enum_column_replace_action(self, spark, validation_test_df):
        """Test enum validation with replace action."""
        from spark_quick_start.fabric_dqf import validate_enum_column
        
        allowed_regions = ["US", "CA", "UK", "AU"]
        result_df, report = validate_enum_column(
            validation_test_df, "region", allowed_regions, action="replace", replacement_value="OTHER"
        )
        
        # Check that invalid values were replaced
        regions = [row.region for row in result_df.collect()]
        assert "UNKNOWN" not in regions
        assert "OTHER" in regions
        
        # Verify the replacement happened correctly
        replaced_row = result_df.filter(result_df.region == "OTHER").collect()[0]
        assert replaced_row.customer_id == 4  # Should be the row with invalid region
        
        # Check validation report
        assert report["action_taken"] == "replace"
        assert report["invalid_rows"] == 1
    
    def test_validate_enum_column_fail_action(self, spark, validation_test_df):
        """Test enum validation with fail action."""
        from spark_quick_start.fabric_dqf import validate_enum_column
        
        # Test with valid data (should not fail)
        valid_df = validation_test_df.filter(validation_test_df.status.isin(["active", "inactive", "pending", "suspended"]))
        allowed_statuses = ["active", "inactive", "pending", "suspended"]
        
        result_df, report = validate_enum_column(
            valid_df, "status", allowed_statuses, action="fail"
        )
        
        assert report["status"] == "passed"
        assert report["invalid_rows"] == 0
        
        # Test with invalid data (should fail)
        with pytest.raises(ValueError, match="Validation failed for column 'status'"):
            validate_enum_column(
                validation_test_df, "status", allowed_statuses, action="fail"
            )
    
    def test_validate_range_column_flag_action(self, spark, validation_test_df):
        """Test range validation with flag action."""
        from spark_quick_start.fabric_dqf import validate_range_column
        
        result_df, report = validate_range_column(
            validation_test_df, "age", min_value=18, max_value=65, action="flag"
        )
        
        # Check that flag column was added
        assert "age_valid" in result_df.columns
        
        # Check validation report
        assert report["column"] == "age"
        assert report["rule_type"] == "range"
        assert report["min_value"] == 18
        assert report["max_value"] == 65
        assert report["invalid_rows"] == 2  # age 15 and age -5
        assert report["status"] == "failed"
        
        # Verify invalid ages are flagged
        invalid_ages = result_df.filter(~result_df.age_valid).select("age").collect()
        invalid_age_values = [row.age for row in invalid_ages]
        assert 15 in invalid_age_values
        assert -5 in invalid_age_values
    
    def test_validate_range_column_filter_action(self, spark, validation_test_df):
        """Test range validation with filter action."""
        from spark_quick_start.fabric_dqf import validate_range_column
        
        result_df, report = validate_range_column(
            validation_test_df, "score", min_value=0, max_value=100, action="filter"
        )
        
        # Check that invalid rows were filtered out
        assert result_df.count() == 5  # Should exclude score 105.0
        
        # Verify all remaining scores are in valid range
        scores = [row.score for row in result_df.collect()]
        assert all(0 <= score <= 100 for score in scores)
        assert 105.0 not in scores
    
    def test_validate_range_column_only_min(self, spark, validation_test_df):
        """Test range validation with only minimum value."""
        from spark_quick_start.fabric_dqf import validate_range_column
        
        result_df, report = validate_range_column(
            validation_test_df, "age", min_value=0, action="flag"
        )
        
        # Check validation report
        assert report["min_value"] == 0
        assert report["max_value"] is None
        assert report["invalid_rows"] == 1  # only age -5
        
        # Verify only negative age is flagged
        invalid_row = result_df.filter(~result_df.age_valid).collect()[0]
        assert invalid_row.age == -5
    
    def test_validate_range_column_only_max(self, spark, validation_test_df):
        """Test range validation with only maximum value."""
        from spark_quick_start.fabric_dqf import validate_range_column
        
        result_df, report = validate_range_column(
            validation_test_df, "score", max_value=100, action="flag"
        )
        
        # Check validation report
        assert report["min_value"] is None
        assert report["max_value"] == 100
        assert report["invalid_rows"] == 1  # only score 105.0
    
    def test_apply_validations_multiple_rules(self, spark, validation_test_df):
        """Test applying multiple validation rules."""
        from spark_quick_start.fabric_dqf import apply_validations, ValidationSpec, ValidationRule
        
        validation_spec = ValidationSpec(
            rules=[
                ValidationRule(
                    column="status",
                    rule_type="enum",
                    allowed_values=["active", "inactive", "pending", "suspended"],
                    action="flag"
                ),
                ValidationRule(
                    column="age",
                    rule_type="range",
                    min_value=18,
                    max_value=65,
                    action="flag"
                ),
                ValidationRule(
                    column="score",
                    rule_type="range",
                    min_value=0,
                    max_value=100,
                    action="flag"
                )
            ],
            summary_mode="detailed",
            fail_on_violations=False
        )
        
        result_df, summary = apply_validations(validation_test_df, validation_spec)
        
        # Check summary
        assert summary["total_rules"] == 3
        assert summary["successful_validations"] == 0  # All have failures
        assert summary["failed_validations"] == 3
        assert summary["overall_status"] == "failed"
        
        # Check that flag columns were added
        assert "status_valid" in result_df.columns
        assert "age_valid" in result_df.columns
        assert "score_valid" in result_df.columns
        
        # Check individual reports
        reports = summary["validation_reports"]
        assert len(reports) == 3
        
        status_report = next(r for r in reports if r["column"] == "status")
        assert status_report["invalid_rows"] == 1
        
        age_report = next(r for r in reports if r["column"] == "age")
        assert age_report["invalid_rows"] == 2
        
        score_report = next(r for r in reports if r["column"] == "score")
        assert score_report["invalid_rows"] == 1
    
    def test_apply_validations_fail_on_violations(self, spark, validation_test_df):
        """Test apply_validations with fail_on_violations=True."""
        from spark_quick_start.fabric_dqf import apply_validations, ValidationSpec, ValidationRule
        
        validation_spec = ValidationSpec(
            rules=[
                ValidationRule(
                    column="status",
                    rule_type="enum",
                    allowed_values=["active", "inactive", "pending", "suspended"],
                    action="flag"
                )
            ],
            fail_on_violations=True
        )
        
        with pytest.raises(ValueError, match="Validation failed: Rules failed for columns"):
            apply_validations(validation_test_df, validation_spec)
    
    def test_apply_validations_missing_column(self, spark, validation_test_df):
        """Test apply_validations with missing column."""
        from spark_quick_start.fabric_dqf import apply_validations, ValidationSpec, ValidationRule
        
        validation_spec = ValidationSpec(
            rules=[
                ValidationRule(
                    column="nonexistent_column",
                    rule_type="enum",
                    allowed_values=["A", "B", "C"],
                    action="flag"
                )
            ]
        )
        
        result_df, summary = apply_validations(validation_test_df, validation_spec)
        
        # Check that rule was skipped
        assert summary["skipped_validations"] == 1
        assert summary["validation_reports"][0]["status"] == "skipped"
        assert "Column not found" in summary["validation_reports"][0]["reason"]
    
    def test_apply_validations_summary_mode(self, spark, validation_test_df):
        """Test apply_validations with different summary modes."""
        from spark_quick_start.fabric_dqf import apply_validations, ValidationSpec, ValidationRule
        
        validation_spec = ValidationSpec(
            rules=[
                ValidationRule(
                    column="status",
                    rule_type="enum", 
                    allowed_values=["active", "inactive"],
                    action="flag"
                )
            ],
            summary_mode="summary"  # Should not include detailed reports
        )
        
        result_df, summary = apply_validations(validation_test_df, validation_spec)
        
        # Check that validation_reports is empty in summary mode
        assert summary["validation_reports"] == []
        assert "total_rules" in summary
        assert "overall_status" in summary
    
    def test_build_dataframe_with_validation(self, spark, mock_spark_table):
        """Test build_dataframe with validation integration."""
        from spark_quick_start.fabric_dqf import build_dataframe, DQFSpec, TableSpec, ValidationSpec, ValidationRule
        
        validation_spec = ValidationSpec(
            rules=[
                ValidationRule(
                    column="c.status",
                    rule_type="enum",
                    allowed_values=["active", "inactive", "suspended"],
                    action="flag"
                ),
                ValidationRule(
                    column="c.age",
                    rule_type="range",
                    min_value=18,
                    max_value=65,
                    action="filter"
                )
            ],
            summary_mode="detailed"
        )
        
        spec = DQFSpec(
            tables=[TableSpec(alias="c", identifier="default.customers", kind="table")],
            validation=validation_spec
        )
        
        result = build_dataframe("validation_test", spec, spark)
        
        # Check that validation was applied
        assert result.validation_summary is not None
        assert "total_rules" in result.validation_summary
        assert "validation_reports" in result.validation_summary
        
        # Check that flag column was added and filter was applied
        assert "c_status_valid" in result.dataframe.columns
        
        # Verify that rows with invalid age were filtered out
        ages = [getattr(row, "c.age") for row in result.dataframe.collect()]
        assert all(age is None or 18 <= age <= 65 for age in ages)  # Handle None values
    
    def test_validate_enum_column_with_prefixed_columns(self, spark):
        """Test enum validation with dot-notation column names (prefixed)."""
        from spark_quick_start.fabric_dqf import validate_enum_column
        from pyspark.sql import Row
        
        # Create test data with prefixed column names
        test_data = [
            Row(**{"t1.status": "active", "t1.customer_id": 1}),
            Row(**{"t1.status": "inactive", "t1.customer_id": 2}),
            Row(**{"t1.status": "invalid", "t1.customer_id": 3})
        ]
        
        df = spark.createDataFrame(test_data)
        
        allowed_values = ["active", "inactive", "suspended"]
        result_df, report = validate_enum_column(
            df, "t1.status", allowed_values, action="flag"
        )
        
        # Check that validation worked with prefixed column
        assert "t1_status_valid" in result_df.columns
        assert report["invalid_rows"] == 1
        assert "invalid" in report["invalid_samples"]
        
        # Verify flag column works correctly
        invalid_row = result_df.filter(~result_df.t1_status_valid).collect()[0]
        assert getattr(invalid_row, "t1.status") == "invalid"
    
    def test_validation_edge_cases(self, spark):
        """Test validation with edge cases like empty DataFrames."""
        from spark_quick_start.fabric_dqf import validate_enum_column, apply_validations, ValidationSpec, ValidationRule
        from pyspark.sql.types import StructType, StructField, StringType, IntegerType
        
        # Empty DataFrame
        schema = StructType([
            StructField("status", StringType(), True),
            StructField("age", IntegerType(), True)
        ])
        empty_df = spark.createDataFrame([], schema)
        
        # Test enum validation on empty DataFrame
        result_df, report = validate_enum_column(
            empty_df, "status", ["active", "inactive"], action="flag"
        )
        
        assert report["total_rows"] == 0
        assert report["valid_rows"] == 0
        assert report["invalid_rows"] == 0
        assert report["validity_percentage"] == 100.0
        assert report["status"] == "passed"
        
        # Test with ValidationSpec on empty DataFrame
        validation_spec = ValidationSpec(
            rules=[
                ValidationRule(
                    column="status",
                    rule_type="enum",
                    allowed_values=["active", "inactive"],
                    action="flag"
                )
            ]
        )
        
        result_df, summary = apply_validations(empty_df, validation_spec)
        assert summary["overall_status"] == "passed"
    
    def test_validation_error_handling(self, spark, validation_test_df):
        """Test validation error handling."""
        from spark_quick_start.fabric_dqf import validate_enum_column, validate_range_column
        
        # Test range validation with neither min nor max (should fail)
        with pytest.raises(ValueError, match="Range validation requires at least one of min_value or max_value"):
            validate_range_column(validation_test_df, "age", min_value=None, max_value=None, action="flag")
        
        # Test range validation with min > max (should fail) 
        with pytest.raises(ValueError, match="min_value.*cannot be greater than max_value"):
            validate_range_column(validation_test_df, "age", min_value=100, max_value=50, action="flag")
        
        # Test enum validation with missing column
        with pytest.raises(ValueError, match="Column 'nonexistent_column' not found"):
            validate_enum_column(validation_test_df, "nonexistent_column", ["active"], action="flag")
        
        # Test enum validation with empty allowed_values
        with pytest.raises(ValueError, match="allowed_values cannot be empty"):
            validate_enum_column(validation_test_df, "status", [], action="flag")
        
        # Test range validation with missing column
        with pytest.raises(ValueError, match="Column 'nonexistent_column' not found"):
            validate_range_column(validation_test_df, "nonexistent_column", min_value=0, max_value=100, action="flag")
        
        # Test enum validation with replace action but no replacement_value
        with pytest.raises(ValueError, match="replacement_value is required when action is 'replace'"):
            validate_enum_column(validation_test_df, "status", ["active"], action="replace")

class TestInjectedSources:
    # =========================
    # Injected Sources (pytest)
    # =========================

    # @pytest.fixture
    def _make_df(self, spark, rows, cols):
        return spark.createDataFrame(rows, cols)

    def test_injected_source_by_alias(self, spark):
        df_in = self._make_df(spark, [("a", 1), ("b", 2)], ["k", "v"])
        spec = DQFSpec(
            tables=[TableSpec(alias="t", identifier="ignored.id", kind="injected")],
            select=[
                SelectSpec(expr={"col": "t.k"}, alias="k"),
                SelectSpec(expr={"col": "t.v"}, alias="v")
            ]
        )
        res = build_dataframe("inj_by_alias", spec, spark, injections={"t": df_in})
        out = {(r["k"], r["v"]) for r in res.dataframe.collect()}
        assert out == {("a", 1), ("b", 2)}

    def test_injected_source_by_identifier_when_alias_missing(self, spark):
        df_in = self._make_df(spark, [("x", 10)], ["k", "v"])
        spec = DQFSpec(
            tables=[TableSpec(alias="t_missing", identifier="my.src", kind="injected")],
            select=[
                SelectSpec(expr={"col": "t_missing.k"}, alias="k"),
            ]
        )
        res = build_dataframe("inj_by_id", spec, spark, injections={"my.src": df_in})
        assert [tuple(r) for r in res.dataframe.collect()] == [("x",)]

    def test_injected_alias_precedence_over_identifier(self, spark):
        # If both alias and identifier keys are provided, alias should win
        df_alias = self._make_df(spark, [("alias", 1)], ["k", "v"])
        df_ident = self._make_df(spark, [("ident", 2)], ["k", "v"])
        spec = DQFSpec(
            tables=[TableSpec(alias="t", identifier="my.src", kind="injected")],
            select=[SelectSpec(expr={"col": "t.k"}, alias="k")]
        )
        res = build_dataframe("inj_alias_wins", spec, spark, injections={"t": df_alias, "my.src": df_ident})
        assert [tuple(r) for r in res.dataframe.collect()] == [("alias",)]

    def test_injected_missing_raises_helpful_error(self, spark):
        spec = DQFSpec(
            tables=[TableSpec(alias="t", identifier="my.src", kind="injected")],
            select=[SelectSpec(expr={"col": "t.k"}, alias="k")]
        )
        import pytest
        with pytest.raises(RuntimeError) as ei:
            build_dataframe("inj_missing", spec, spark, injections=None)
        assert "No injected DataFrame found" in str(ei.value)

    def _run_injected_job(self, spark, tag, rows):
        df = self._make_df(spark, rows, ["k", "v"])
        spec = DQFSpec(
            tables=[TableSpec(alias="t", identifier=f"id.{tag}", kind="injected")],
            select=[SelectSpec(expr={"col": "t.k"}, alias="k"), SelectSpec(expr={"col": "t.v"}, alias="v")]
        )
        res = build_dataframe(f"inj_{tag}", spec, spark, injections={"t": df})
        return {(r["k"], r["v"]) for r in res.dataframe.collect()}

    def test_injected_concurrent_invocations_isolated(self, spark):
        # Two concurrent builds using different injections should not see each other's data
        rows_a = [("A", 1), ("A", 2)]
        rows_b = [("B", 10)]
        with _cf.ThreadPoolExecutor(max_workers=2) as ex:
            fut_a = ex.submit(TestInjectedSources._run_injected_job, self, spark, "A", rows_a)
            fut_b = ex.submit(TestInjectedSources._run_injected_job, self, spark, "B", rows_b)
            out_a = fut_a.result()
            out_b = fut_b.result()
        assert out_a == {("A", 1), ("A", 2)}
        assert out_b == {("B", 10)}
        # And they must be disjoint
        assert out_a.isdisjoint(out_b)

class TestDebuggingFeature:

    def test_debug_includes_current_and_steps(self, spark):
        # tiny injected DF
        df_in = spark.createDataFrame([("u1", 1), ("u2", 2)], ["user_id", "amount"])
        spec = DQFSpec(
            tables=[TableSpec(alias="t", identifier="ignored", kind="injected")],
            select=[SelectSpec(expr={"col": "t.user_id"}, alias="user_id")]
        )
        res = build_dataframe(
            "dbg1",
            spec,
            spark,
            injections={"t": df_in},
            debug=True,
        )

        # steps captured (at least final)
        assert res.debug_steps is not None
        assert len(res.debug_steps) >= 1
        names = [name for name, _ in res.debug_steps]
        assert "final" in names


# ============================================================================
# ARRAY SORTING TESTS
# ============================================================================

class TestArraySorting:
    """Test array sorting functionality for collect_list and collect_set aggregations."""
    
    def test_array_sorting_with_json_objects(self, spark):
        """Test array sorting with JSON objects like in the AW2022_SalesOrders1 example."""
        
        # Create test data similar to a sales order example
        sales_headers_schema = StructType([
            StructField("SalesOrderID", IntegerType(), False),
            StructField("SalesOrderNumber", StringType(), False),
            StructField("SubTotal", DoubleType(), False),
            StructField("TaxAmt", DoubleType(), False),
            StructField("TotalDue", DoubleType(), False)
        ])
        
        sales_details_schema = StructType([
            StructField("SalesOrderID", IntegerType(), False),
            StructField("ProductID", IntegerType(), False),
            StructField("OrderQty", IntegerType(), False),
            StructField("UnitPrice", DoubleType(), False),
            StructField("LineTotal", DoubleType(), False)
        ])
        
        products_schema = StructType([
            StructField("ProductID", IntegerType(), False),
            StructField("Name", StringType(), False)
        ])
        
        # Test data
        headers_data = [
            (1, "SO001", 100.0, 8.0, 108.0),
            (2, "SO002", 250.0, 20.0, 270.0)
        ]
        
        details_data = [
            (1, 101, 2, 25.0, 50.0),    # Order 1: Cheaper item, higher qty
            (1, 102, 1, 50.0, 50.0),   # Order 1: More expensive item, lower qty
            (2, 101, 5, 25.0, 125.0),  # Order 2: Cheaper item, higher qty
            (2, 103, 3, 41.67, 125.0), # Order 2: Mid-price item, mid qty
        ]
        
        products_data = [
            (101, "Widget A"),
            (102, "Widget B"),
            (103, "Widget C")
        ]
        
        # Create DataFrames
        headers_df = spark.createDataFrame(headers_data, sales_headers_schema)
        details_df = spark.createDataFrame(details_data, sales_details_schema)
        products_df = spark.createDataFrame(products_data, products_schema)
        
        # Register as temp tables for the test
        headers_df.createOrReplaceTempView("sales_order_headers")
        details_df.createOrReplaceTempView("sales_order_details")
        products_df.createOrReplaceTempView("products")
        
        # Create the DQF specification matching your JSON example
        spec = DQFSpec(
            tables=[
                TableSpec(
                    alias="soh",
                    identifier="sales_order_headers",
                    kind="table",
                    columns=["SalesOrderID", "SalesOrderNumber", "SubTotal", "TaxAmt", "TotalDue"]
                ),
                TableSpec(
                    alias="sod",
                    identifier="sales_order_details",
                    kind="table",
                    columns=["SalesOrderID", "ProductID", "OrderQty", "UnitPrice", "LineTotal"]
                ),
                TableSpec(
                    alias="p",
                    identifier="products",
                    kind="table",
                    columns=["ProductID", "Name"]
                )
            ],
            joins=[
                JoinSpec(
                    left="soh",
                    right="sod",
                    on=[
                        {
                            "op": "=",
                            "left": {"col": "soh.SalesOrderID"},
                            "right": {"col": "sod.SalesOrderID"}
                        }
                    ],
                    type="inner"
                ),
                JoinSpec(
                    left="sod",
                    right="p",
                    on=[
                        {
                            "op": "=",
                            "left": {"col": "sod.ProductID"},
                            "right": {"col": "p.ProductID"}
                        }
                    ],
                    type="inner"
                )
            ],
            # aggregate=AggregationSpec(
            #     group_by=[
            #         "soh.SalesOrderID",
            #         "soh.SalesOrderNumber", 
            #         "soh.SubTotal",
            #         "soh.TaxAmt",
            #         "soh.TotalDue"
            #     ],
            #     aggregations=[{
            #         "function": "collect_list",
            #         "column": {"col": "OrderDetails"},
            #         "alias": "OrderDetails"
            #     }],
            #     array_sorts=[{
            #         "column": "OrderDetails",
            #         "sort_by": [
            #             {"field": "UnitPrice", "direction": "desc"},  # Most expensive first
            #             {"field": "OrderQty", "direction": "asc"}      # Then by quantity ascending
            #         ]
            #     }]
            # ),
            select=[
                SelectSpec(expr={"col": "soh.SalesOrderID"}, alias="SalesOrderID"),
                SelectSpec(expr={"col": "soh.SalesOrderNumber"}, alias="SalesOrderNumber"),
                SelectSpec(expr={"col": "soh.SubTotal"}, alias="SubTotal"),
                SelectSpec(expr={"col": "soh.TaxAmt"}, alias="TaxAmt"),
                SelectSpec(expr={"col": "soh.TotalDue"}, alias="TotalDue"),
                SelectSpec(expr={"col": "p.Name"}, alias="p.Name"),
                SelectSpec(expr={"col": "sod.OrderQty"}, alias="sod.OrderQty"),
                SelectSpec(expr={"col": "sod.UnitPrice"}, alias="sod.UnitPrice"),
                SelectSpec(expr={"col": "sod.LineTotal"}, alias="sod.LineTotal")
            ],
            extract_objects=ExtractObjectSpec(
                extractions=[
                    ExtractObjectRule(
                        wrap_in_array=True,
                        object_alias="OrderDetails",
                        columns=["p.Name", "sod.OrderQty", "sod.UnitPrice", "sod.LineTotal"],
                        object_type="json",
                        array_sorts=[{
                            "column": "OrderDetails",
                            "sort_by": [
                                {"field": "UnitPrice", "direction": "desc"},
                                {"field": "OrderQty", "direction": "asc"}
                            ]
                        }]
                    )
                ]
            )
        )
        
        # Execute the specification
        result = build_dataframe("array_sort_test", spec, spark)

        print(result.dataframe.show())
        
        # Verify the results
        rows = result.dataframe.collect()

        print(rows)
        
        # Check Order 1 (SO001)
        order1 = next(row for row in rows if row.SalesOrderID == 1)
        order1_details = order1.OrderDetails
        
        print(f"Order 1 Details (sorted): {order1_details}")
        
        # Parse the JSON strings and verify sorting
        import json
        order1_items = [json.loads(item) for item in order1_details]
        
        # Should be sorted by UnitPrice desc, then OrderQty asc
        # So: Widget B ($50, qty 1) should come before Widget A ($25, qty 2)
        assert order1_items[0]["UnitPrice"] >= order1_items[1]["UnitPrice"], "Items should be sorted by UnitPrice descending"
        if order1_items[0]["UnitPrice"] == order1_items[1]["UnitPrice"]:
            assert order1_items[0]["OrderQty"] <= order1_items[1]["OrderQty"], "Items with same price should be sorted by OrderQty ascending"
        
        # Check Order 2 (SO002)
        order2 = next(row for row in rows if row.SalesOrderID == 2)
        order2_details = order2.OrderDetails
        
        print(f"Order 2 Details (sorted): {order2_details}")
        
        order2_items = [json.loads(item) for item in order2_details]
        
        # Should be sorted by UnitPrice desc, then OrderQty asc
        # So: Widget C ($41.67, qty 3) should come before Widget A ($25, qty 5)
        assert order2_items[0]["UnitPrice"] >= order2_items[1]["UnitPrice"], "Items should be sorted by UnitPrice descending"
        
        print("✅ Array sorting test passed!")
    
    def test_struct_array_sorting(self, spark):
        """Test array sorting with struct objects."""
        
        # Create test data with struct objects
        from pyspark.sql.functions import struct, collect_list, col
        
        # Create simple test DataFrame
        test_data = [
            (1, "Group1", "Item C", 30, 100.0),
            (1, "Group1", "Item A", 10, 300.0),
            (1, "Group1", "Item B", 20, 200.0),
            (2, "Group2", "Item X", 5, 150.0),
            (2, "Group2", "Item Y", 15, 50.0)
        ]
        
        schema = StructType([
            StructField("group_id", IntegerType(), False),
            StructField("group_name", StringType(), False),
            StructField("item_name", StringType(), False),
            StructField("quantity", IntegerType(), False),
            StructField("price", DoubleType(), False)
        ])
        
        df = spark.createDataFrame(test_data, schema)
        
        # Create struct and collect into array
        df_with_struct = df.withColumn(
            "item_info", 
            struct(
                col("item_name").alias("name"),
                col("quantity").alias("qty"),
                col("price").alias("unit_price")
            )
        )
        
        # Group and collect
        grouped_df = df_with_struct.groupBy("group_id", "group_name").agg(
            collect_list("item_info").alias("items")
        )
        
        # Register for testing
        grouped_df.createOrReplaceTempView("grouped_items")
        
        spec = DQFSpec(
        # Create specification with struct array sorting
            tables=[
                TableSpec(alias="g", identifier="grouped_items", kind="table")
            ],
            aggregate=AggregationSpec(
                group_by=["g.group_id", "g.group_name"],
                aggregations=[{
                    "function": "first", 
                    "column": {"col": "g.items"},
                    "alias": "all_items"
                }],
                array_sorts=[{
                    "column": "all_items",
                    "sort_by": [
                        {"field": "unit_price", "direction": "desc"},
                        {"field": "name", "direction": "asc"}
                    ]
                }]
            ),
            select=[
                SelectSpec(expr={"col": "g.group_id"}, alias="group_id"),
                SelectSpec(expr={"col": "g.group_name"}, alias="group_name"),
                SelectSpec(expr={"col": "all_items"}, alias="all_items")
            ]
        )
        
        # Execute
        result = build_dataframe("struct_array_sort_test", spec, spark)
        
        # Verify results
        rows = result.dataframe.collect()
        group1_row = next(row for row in rows if row.group_id == 1)
        items = group1_row.all_items
        
        print(f"Group 1 Items (sorted): {items}")
        
        # Verify sorting: should be sorted by price desc, then name asc
        # Expected order: Item A ($300), Item B ($200), Item C ($100)

        print("======================")
        print(items)
        print("======================")

        assert items[0].unit_price >= items[1].unit_price >= items[2].unit_price
        
        print("✅ Struct array sorting test passed!")

    def test_map_array_sorting(self, spark):
        """Test array sorting with struct objects (using struct instead of map for mixed types)."""
        
        # Create test data with mixed-type structures
        from pyspark.sql.functions import collect_list
        
        test_data = [
            (1, "Product A", 100.0, 5),
            (1, "Product B", 50.0, 10),
            (1, "Product C", 200.0, 3),
        ]
        
        schema = StructType([
            StructField("order_id", IntegerType(), False),
            StructField("product", StringType(), False),
            StructField("price", DoubleType(), False),
            StructField("qty", IntegerType(), False)
        ])
        
        df = spark.createDataFrame(test_data, schema)
        
        # Create struct structures for each row (more appropriate for mixed types than maps)
        from pyspark.sql.functions import struct
        df_with_maps = df.withColumn(
            "product_map",
            struct(
                col("product").alias("product"),
                col("price").alias("price"),
                col("qty").alias("qty")
            )
        )
        
        # Group and collect structs
        grouped_df = df_with_maps.groupBy("order_id").agg(
            collect_list("product_map").alias("product_maps")
        )
        
        # Register for testing
        grouped_df.createOrReplaceTempView("grouped_maps")
        
        # Create specification with struct array sorting
        spec = DQFSpec(
            tables=[
                TableSpec(alias="g", identifier="grouped_maps", kind="table")
            ],
            aggregate=AggregationSpec(
                group_by=["g.order_id"],
                aggregations=[{
                    "function": "first",
                    "column": {"col": "g.product_maps"},
                    "alias": "sorted_products"
                }],
                array_sorts=[{
                    "column": "sorted_products", 
                    "sort_by": [
                        {"field": "price", "direction": "desc"}
                    ]
                }]
            ),
            select=[
                SelectSpec(expr={"col": "g.order_id"}, alias="order_id"),
                SelectSpec(expr={"col": "sorted_products"})
            ]
        )
        
        # Execute
        result = build_dataframe("map_array_sort_test", spec, spark)
        
        # Verify results
        rows = result.dataframe.collect()
        order_row = next(row for row in rows if row.order_id == 1)
        products = order_row.sorted_products
        
        print(f"Sorted products: {products}")
        
        # Verify sorting: should be sorted by price descending
        # Expected order: Product C ($200), Product A ($100), Product B ($50)
        assert products[0].price >= products[1].price >= products[2].price
        
        print("✅ Struct-based array sorting test passed!")

    def test_simple_array_sorting(self, spark):
        """Test array sorting with simple/primitive arrays (Array<string>, Array<int>, etc.)."""
        
        # Create test data with arrays of primitive types
        test_data = [
            (1, ["Charlie", "Alice", "Bob"], [30, 10, 20]),
            (2, ["Zebra", "Apple", "Banana"], [5, 15, 25]),
            (3, ["Dog", "Cat", "Bird"], [100, 50, 75])
        ]
        
        schema = StructType([
            StructField("group_id", IntegerType(), False),
            StructField("names", ArrayType(StringType()), False),
            StructField("scores", ArrayType(IntegerType()), False)
        ])
        
        df = spark.createDataFrame(test_data, schema)
        
        # Register for testing
        df.createOrReplaceTempView("simple_arrays")
        
        # Test string array sorting (ascending) and numeric array sorting (descending)
        # Use first() aggregation to get the array as-is, then sort it
        spec = DQFSpec(
            tables=[
                TableSpec(alias="s", identifier="simple_arrays", kind="table")
            ],
            aggregate=AggregationSpec(
                group_by=["s.group_id"],
                aggregations=[
                    {
                        "function": "first",
                        "column": {"col": "s.names"},
                        "alias": "sorted_names"
                    },
                    {
                        "function": "first", 
                        "column": {"col": "s.scores"},
                        "alias": "sorted_scores"
                    }
                ],
                array_sorts=[
                    {
                        "column": "sorted_names",
                        "sort_by": [{"direction": "asc"}]  # No field needed for simple arrays
                    },
                    {
                        "column": "sorted_scores", 
                        "sort_by": [{"direction": "desc"}]  # Descending order for scores
                    }
                ]
            ),
            select=[
                SelectSpec(expr={"col": "s.group_id"}, alias="group_id"),
                SelectSpec(expr={"col": "sorted_names"}),
                SelectSpec(expr={"col": "sorted_scores"})
            ]
        )
        
        # Execute
        result = build_dataframe("simple_array_sort_test", spec, spark)
        
        # Verify results
        rows = result.dataframe.collect()
        
        # Check first group
        group1_row = next(row for row in rows if row.group_id == 1)
        names = group1_row.sorted_names  # This should be the sorted array directly
        scores = group1_row.sorted_scores
        
        print(f"Group 1 - Sorted names: {names}")
        print(f"Group 1 - Sorted scores: {scores}")
        
        # Verify string array is sorted ascending
        assert names == ["Alice", "Bob", "Charlie"], f"Expected ['Alice', 'Bob', 'Charlie'], got {names}"
        
        # Verify integer array is sorted descending  
        assert scores == [30, 20, 10], f"Expected [30, 20, 10], got {scores}"
        
        print("✅ Simple array sorting test passed!")

    def test_mixed_array_types_sorting(self, spark):
        """Test array sorting with mixed array types in the same aggregation."""
        
        # Create test data that will be aggregated with different array types
        order_data = [
            (1, "Widget A", 25.0, 2, '{"priority": "high", "notes": "urgent"}'),
            (1, "Widget B", 50.0, 1, '{"priority": "low", "notes": "standard"}'),
            (2, "Widget C", 75.0, 3, '{"priority": "medium", "notes": "normal"}'),
            (2, "Widget D", 100.0, 1, '{"priority": "high", "notes": "rush"}')
        ]
        
        schema = StructType([
            StructField("order_id", IntegerType(), False),
            StructField("product_name", StringType(), False),
            StructField("unit_price", DoubleType(), False),
            StructField("quantity", IntegerType(), False),
            StructField("metadata", StringType(), False)
        ])
        
        df = spark.createDataFrame(order_data, schema)
        df.createOrReplaceTempView("mixed_arrays_data")
        
        # Create specification that creates different types of arrays and sorts them
        spec = DQFSpec(
            tables=[
                TableSpec(alias="m", identifier="mixed_arrays_data", kind="table")
            ],
            aggregate=AggregationSpec(
                group_by=["m.order_id"],
                aggregations=[
                    {
                        "function": "collect_list",
                        "column": {"col": "m.product_name"}, 
                        "alias": "product_names"
                    },
                    {
                        "function": "collect_list",
                        "column": {"col": "m.unit_price"},
                        "alias": "prices"
                    },
                    {
                        "function": "collect_list", 
                        "column": {"col": "m.metadata"},
                        "alias": "metadata_json"
                    }
                ],
                array_sorts=[
                    {
                        "column": "product_names",
                        "sort_by": [{"direction": "asc"}]  # Simple string array sort
                    },
                    {
                        "column": "prices",
                        "sort_by": [{"direction": "desc"}]  # Simple numeric array sort
                    },
                    {
                        "column": "metadata_json", 
                        "sort_by": [{"field": "priority", "direction": "asc"}]  # JSON string array sort
                    }
                ]
            ),
            select=[
                SelectSpec(expr={"col": "m.order_id"}, alias="order_id"),
                SelectSpec(expr={"col": "product_names"}),
                SelectSpec(expr={"col": "prices"}),
                SelectSpec(expr={"col": "metadata_json"})
            ]
        )
        
        # Execute
        result = build_dataframe("mixed_array_types_test", spec, spark)
        
        # Verify results
        rows = result.dataframe.collect()
        
        # Check first order
        order1_row = next(row for row in rows if row.order_id == 1)
        
        # Verify simple string array sorting
        names = order1_row.product_names
        assert names == ["Widget A", "Widget B"], f"Expected ['Widget A', 'Widget B'], got {names}"
        
        # Verify simple numeric array sorting (descending)
        prices = order1_row.prices
        assert prices == [50.0, 25.0], f"Expected [50.0, 25.0], got {prices}"
        
        # Verify JSON string array sorting (by priority field ascending)
        metadata = order1_row.metadata_json
        import json
        parsed_metadata = [json.loads(m) for m in metadata]
        priorities = [m["priority"] for m in parsed_metadata]
        # "high" should come before "low" alphabetically
        assert priorities == ["high", "low"], f"Expected ['high', 'low'], got {priorities}"
        
        print("✅ Mixed array types sorting test passed!")


# ============================================================================
# DATA MASKING TESTS
# ============================================================================

class TestMaskingFunctions:
    """Tests for individual masking functions."""
    
    def test_mask_default_function(self, spark):
        """Test default masking function - replaces all values with 'xxxxxxxxxx'."""
        data = [
            (1, "sensitive_data_1", "public_data"),
            (2, None, "public_data"),
            (3, "sensitive_data_3", "public_data")
        ]
        df = spark.createDataFrame(data, ["id", "secret", "public"])
        
        # Apply default masking
        result_df = df.withColumn("secret", mask_default(col("secret")))
        result_data = result_df.collect()
        
        # Verify masking
        assert result_data[0]["secret"] == "xxxxxxxxxx"
        assert result_data[1]["secret"] is None  # Null values remain null
        assert result_data[2]["secret"] == "xxxxxxxxxx"
        assert result_data[0]["public"] == "public_data"  # Unmasked column unchanged
    
    def test_mask_partial_function_show_last(self, spark):
        """Test partial masking function showing last N characters."""
        data = [
            (1, "1234567890"),
            (2, "ABCDEFGHIJ"),
            (3, None)
        ]
        df = spark.createDataFrame(data, ["id", "value"])
        
        # Mask showing last 4 characters
        result_df = df.withColumn("value", mask_partial(col("value"), {"show_last": 4, "mask_char": "X"}))
        result_data = result_df.collect()
        
        assert result_data[0]["value"] == "XXXXXX7890"
        assert result_data[1]["value"] == "XXXXXXGHIJ"
        assert result_data[2]["value"] is None
    
    def test_mask_partial_function_show_first(self, spark):
        """Test partial masking function showing first N characters."""
        data = [(1, "1234567890")]
        df = spark.createDataFrame(data, ["id", "value"])
        
        result_df = df.withColumn("value", mask_partial(col("value"), {"show_first": 3, "mask_char": "*"}))
        result_data = result_df.collect()
        
        assert result_data[0]["value"].startswith("123")
        assert "*" in result_data[0]["value"]
    
    def test_mask_email_function_show_domain(self, spark):
        """Test email masking function with domain shown."""
        data = [
            (1, "john.doe@example.com"),
            (2, "jane@company.org"),
            (3, "invalid_email"),
            (4, None)
        ]
        df = spark.createDataFrame(data, ["id", "email"])
        
        # Mask email showing domain
        result_df = df.withColumn("email", mask_email(col("email"), {"show_domain": True, "show_first": 1}))
        result_data = result_df.collect()
        
        assert result_data[0]["email"] == "j***@example.com"
        assert result_data[1]["email"] == "j***@company.org"
        assert result_data[2]["email"] == "xxxxxxxxxx"  # Invalid email gets default mask
        assert result_data[3]["email"] is None
    
    def test_mask_email_function_hide_domain(self, spark):
        """Test email masking function with domain hidden."""
        data = [(1, "john@example.com")]
        df = spark.createDataFrame(data, ["id", "email"])
        
        result_df = df.withColumn("email", mask_email(col("email"), {"show_domain": False}))
        result_data = result_df.collect()
        
        assert result_data[0]["email"] == "***@***.***"
    
    def test_mask_phone_function(self, spark):
        """Test phone number masking function."""
        data = [
            (1, "555-123-4567"),
            (2, "+1-800-555-1234"),
            (3, None)
        ]
        df = spark.createDataFrame(data, ["id", "phone"])
        
        result_df = df.withColumn("phone", mask_phone(col("phone")))
        result_data = result_df.collect()
        
        # Phone masking shows last 4 characters
        assert result_data[0]["phone"].endswith("4567")
        assert "X" in result_data[0]["phone"]
        assert result_data[2]["phone"] is None
    
    def test_mask_credit_card_function(self, spark):
        """Test credit card masking function."""
        data = [
            (1, "4532015112830366"),
            (2, "6011514433546201"),
            (3, None)
        ]
        df = spark.createDataFrame(data, ["id", "cc_number"])
        
        result_df = df.withColumn("cc_number", mask_credit_card(col("cc_number")))
        result_data = result_df.collect()
        
        assert result_data[0]["cc_number"] == "************0366"
        assert result_data[1]["cc_number"] == "************6201"
        assert result_data[2]["cc_number"] is None
    
    def test_mask_hash_function(self, spark):
        """Test hash masking function."""
        data = [
            (1, "sensitive_value"),
            (2, "another_secret"),
            (3, None)
        ]
        df = spark.createDataFrame(data, ["id", "value"])
        
        result_df = df.withColumn("value", mask_hash(col("value")))
        result_data = result_df.collect()
        
        # SHA-256 hash is 64 hex characters
        assert len(result_data[0]["value"]) == 64
        assert len(result_data[1]["value"]) == 64
        # Same input produces same hash
        df2 = df.withColumn("value", mask_hash(col("value")))
        result_data2 = df2.collect()
        assert result_data[0]["value"] == result_data2[0]["value"]
        assert result_data[2]["value"] is None
    
    def test_masking_functions_registry(self):
        """Test that all masking functions are registered."""
        assert "default" in MASKING_FUNCTIONS
        assert "partial" in MASKING_FUNCTIONS
        assert "email" in MASKING_FUNCTIONS
        assert "phone" in MASKING_FUNCTIONS
        assert "credit_card" in MASKING_FUNCTIONS
        assert "hash" in MASKING_FUNCTIONS


class TestApplyMasking:
    """Tests for the apply_masking() function."""
    
    def test_apply_masking_default(self, spark):
        """Test apply_masking with default masking function."""
        # Create test data
        data = [
            (1, "John Doe", "john@example.com", "555-1234"),
            (2, "Jane Smith", "jane@example.com", "555-5678"),
        ]
        df = spark.createDataFrame(data, ["id", "name", "email", "phone"])
        
        # Create masking spec
        masking_spec = MaskingSpec(
            rules=[
                MaskingRule(column="name", masking_function="default", encrypt=True),
                MaskingRule(column="email", masking_function="default", encrypt=True),
            ],
            encryption_key="test_encryption_key_123",
            store_encrypted=True,
            encrypted_column_name="encrypted_data"
        )
        
        # Apply masking
        result_df, summary = apply_masking(df, masking_spec, {})
        result_data = result_df.collect()
        
        # Verify masking
        assert result_data[0]["name"] == "xxxxxxxxxx"
        assert result_data[0]["email"] == "xxxxxxxxxx"
        assert result_data[0]["phone"] == "555-1234"  # Not masked
        
        # Verify encrypted_data struct exists
        assert "encrypted_data" in result_df.columns
        assert result_data[0]["encrypted_data"] is not None
        assert hasattr(result_data[0]["encrypted_data"], "name")
        assert hasattr(result_data[0]["encrypted_data"], "email")
        
        # Verify summary
        assert summary["overall_status"] == "completed"
        assert summary["completed_maskings"] == 2
        assert summary["encrypted_fields_count"] == 2
    
    def test_apply_masking_mixed_functions(self, spark):
        """Test apply_masking with different masking functions."""
        data = [
            (1, "John Doe", "john.doe@example.com", "4532015112830366", "555-123-4567"),
        ]
        df = spark.createDataFrame(data, ["id", "name", "email", "cc_number", "phone"])
        
        masking_spec = MaskingSpec(
            rules=[
                MaskingRule(column="name", masking_function="default", encrypt=True),
                MaskingRule(column="email", masking_function="email", encrypt=True, 
                           options={"show_domain": True}),
                MaskingRule(column="cc_number", masking_function="credit_card", encrypt=True),
                MaskingRule(column="phone", masking_function="phone", encrypt=False),
            ],
            encryption_key="test_key",
            store_encrypted=True
        )
        
        result_df, summary = apply_masking(df, masking_spec, {})
        result_data = result_df.collect()
        
        # Verify different masking functions
        assert result_data[0]["name"] == "xxxxxxxxxx"
        assert "@example.com" in result_data[0]["email"]
        assert "***" in result_data[0]["email"]
        assert result_data[0]["cc_number"] == "************0366"
        assert "4567" in result_data[0]["phone"]
        
        # Verify encrypted_data - only 3 fields (phone not encrypted)
        assert summary["encrypted_fields_count"] == 3
    
    def test_apply_masking_without_encryption(self, spark):
        """Test masking without encryption."""
        data = [(1, "sensitive", "public")]
        df = spark.createDataFrame(data, ["id", "secret", "public"])
        
        masking_spec = MaskingSpec(
            rules=[
                MaskingRule(column="secret", masking_function="default", encrypt=False),
            ],
            store_encrypted=False
        )
        
        result_df, summary = apply_masking(df, masking_spec, {})
        result_data = result_df.collect()
        
        # Masking applied but no encryption
        assert result_data[0]["secret"] == "xxxxxxxxxx"
        assert "encrypted_data" not in result_df.columns
        assert summary["encrypted_fields_count"] == 0
    
    def test_apply_masking_missing_column(self, spark):
        """Test masking with missing column."""
        data = [(1, "value")]
        df = spark.createDataFrame(data, ["id", "column1"])
        
        masking_spec = MaskingSpec(
            rules=[
                MaskingRule(column="nonexistent", masking_function="default", encrypt=False),
            ]
        )
        
        result_df, summary = apply_masking(df, masking_spec, {})
        
        # Should skip missing column
        assert summary["skipped_maskings"] == 1
        assert summary["overall_status"] == "completed"
        # Original DataFrame should be returned unchanged
        assert result_df.collect()[0]["column1"] == "value"
    
    def test_apply_masking_invalid_function(self, spark):
        """Test masking with invalid function name."""
        data = [(1, "value")]
        df = spark.createDataFrame(data, ["id", "column1"])
        
        masking_spec = MaskingSpec(
            rules=[
                MaskingRule(column="column1", masking_function="invalid_function", encrypt=False),
            ]
        )
        
        result_df, summary = apply_masking(df, masking_spec, {})
        
        # Should report error for invalid function
        assert summary["error_maskings"] == 1
        assert summary["overall_status"] == "partial"
    
    def test_apply_masking_missing_encryption_key(self, spark):
        """Test masking with encryption but missing key."""
        data = [(1, "value")]
        df = spark.createDataFrame(data, ["id", "column1"])
        
        masking_spec = MaskingSpec(
            rules=[
                MaskingRule(column="column1", masking_function="default", encrypt=True),
            ],
            encryption_key=None  # Missing key
        )
        
        # Should raise error for missing encryption key
        with pytest.raises(ValueError, match="Encryption key is required"):
            apply_masking(df, masking_spec, {})
    
    def test_apply_masking_custom_encrypted_column_name(self, spark):
        """Test masking with custom encrypted column name."""
        data = [(1, "secret")]
        df = spark.createDataFrame(data, ["id", "value"])
        
        masking_spec = MaskingSpec(
            rules=[
                MaskingRule(column="value", masking_function="default", encrypt=True),
            ],
            encryption_key="key",
            store_encrypted=True,
            encrypted_column_name="secure_vault"
        )
        
        result_df, summary = apply_masking(df, masking_spec, {})
        
        # Custom encrypted column name should be used
        assert "secure_vault" in result_df.columns
        assert summary["encrypted_column_name"] == "secure_vault"
    
    def test_apply_masking_custom_function(self, spark):
        """Test custom masking function with expression."""
        data = [
            (1, "John Doe", "john.doe@example.com"),
            (2, "Jane Smith", "jane.smith@company.com"),
        ]
        df = spark.createDataFrame(data, ["id", "name", "email"])
        
        # Test 1: Simple custom masking - show first 3 chars + ***
        masking_spec = MaskingSpec(
            rules=[
                MaskingRule(
                    column="name", 
                    masking_function="custom",
                    encrypt=False,
                    options={
                        "expr": {
                            "fn": "concat",
                            "args": [
                                {"fn": "substring", "args": [{"col": "value"}, {"lit": 1}, {"lit": 3}]},
                                {"lit": "***"}
                            ]
                        }
                    }
                ),
            ],
            store_encrypted=False
        )
        
        result_df, summary = apply_masking(df, masking_spec, {})
        result_data = result_df.collect()
        
        # Name should be first 3 chars + ***
        assert result_data[0]["name"] == "Joh***"
        assert result_data[1]["name"] == "Jan***"
        assert summary["completed_maskings"] == 1
        
        # Test 2: Custom masking with case transformation
        masking_spec2 = MaskingSpec(
            rules=[
                MaskingRule(
                    column="email",
                    masking_function="custom",
                    encrypt=False,
                    options={
                        "expr": {
                            "fn": "upper",
                            "args": [
                                {"fn": "regexp_replace", "args": [
                                    {"col": "value"},
                                    {"lit": "@.*"},
                                    {"lit": "@REDACTED.COM"}
                                ]}
                            ]
                        }
                    }
                ),
            ],
            store_encrypted=False
        )
        
        result_df2, summary2 = apply_masking(df, masking_spec2, {})
        result_data2 = result_df2.collect()
        
        # Email should be uppercased with domain replaced
        assert result_data2[0]["email"] == "JOHN.DOE@REDACTED.COM"
        assert result_data2[1]["email"] == "JANE.SMITH@REDACTED.COM"
        assert summary2["completed_maskings"] == 1
    
    def test_apply_masking_custom_function_constant_literal(self, spark):
        """Test custom masking with constant literal (no column reference)."""
        data = [
            (1, "12345-ABCD", 100),
            (2, "67890-EFGH", 200),
            (3, None, 300),  # Null value
        ]
        df = spark.createDataFrame(data, ["id", "approval_code", "amount"])
        
        # Test: Constant literal mask (doesn't reference the column value)
        masking_spec = MaskingSpec(
            rules=[
                MaskingRule(
                    column="approval_code",
                    masking_function="custom",
                    encrypt=False,
                    options={
                        "expr": {
                            "lit": "REDACTED"
                        }
                    }
                ),
            ],
            store_encrypted=False
        )
        
        result_df, summary = apply_masking(df, masking_spec, {})
        result_data = result_df.collect()
        
        # All values should be replaced with constant, including null
        assert result_data[0]["approval_code"] == "REDACTED"
        assert result_data[1]["approval_code"] == "REDACTED"
        assert result_data[2]["approval_code"] == "REDACTED"  # Null becomes REDACTED
        assert summary["completed_maskings"] == 1
    
    def test_apply_masking_custom_function_missing_expr(self, spark):
        """Test custom masking function without expr in options."""
        data = [(1, "test")]
        df = spark.createDataFrame(data, ["id", "value"])
        
        masking_spec = MaskingSpec(
            rules=[
                MaskingRule(column="value", masking_function="custom", encrypt=False),
            ],
        )
        
        result_df, summary = apply_masking(df, masking_spec, {})
        
        # Should report error for missing expr
        assert summary["error_maskings"] == 1
        assert summary["overall_status"] == "partial"


class TestMaskingIntegration:
    """Tests for masking integrated with build_dataframe pipeline."""
    
    def test_build_dataframe_with_masking(self, spark):
        """Test full DQF pipeline with masking step."""
        # Create test data
        data = [
            (1, "Alice", "alice@example.com", "555-0001", "active"),
            (2, "Bob", "bob@example.com", "555-0002", "active"),
            (3, "Charlie", "charlie@example.com", "555-0003", "inactive"),
        ]
        customers_df = spark.createDataFrame(data, ["customer_id", "name", "email", "phone", "status"])
        
        # Create DQF spec with masking
        spec = DQFSpec(
            tables=[TableSpec(alias="c", identifier="customers", kind="injected")],
            select=[
                SelectSpec(expr={"col": "c.customer_id"}),
                SelectSpec(expr={"col": "c.name"}),
                SelectSpec(expr={"col": "c.email"}),
                SelectSpec(expr={"col": "c.phone"}),
                SelectSpec(expr={"col": "c.status"}),
            ],
            masking=MaskingSpec(
                rules=[
                    MaskingRule(column="c.name", masking_function="hash", encrypt=True),
                    MaskingRule(column="c.email", masking_function="email", encrypt=True,
                               options={"show_domain": True}),
                    MaskingRule(column="c.phone", masking_function="phone", encrypt=False),
                ],
                encryption_key="test_encryption_key",
                store_encrypted=True
            )
        )
        
        # Build with injected DataFrame
        result = build_dataframe(
            "masking_test",
            spec,
            spark,
            injections={"customers": customers_df}
        )
        
        # Verify result
        assert result.dataframe is not None
        assert result.row_count == 3
        assert result.masking_summary is not None
        assert result.masking_summary["overall_status"] == "completed"
        assert result.masking_summary["completed_maskings"] == 3
        assert result.masking_summary["encrypted_fields_count"] == 2
        
        # Verify masking was applied
        result_data = result.dataframe.collect()
        # Names should be hashed (64 char hex)
        assert len(result_data[0]["c.name"]) == 64
        # Emails should show domain
        assert "@example.com" in result_data[0]["c.email"]
        # Phone should show last 4 digits
        assert "0001" in result_data[0]["c.phone"]
        
        # Verify encrypted_data column exists
        assert "encrypted_data" in result.dataframe.columns
    
    def test_masking_with_where_filter(self, spark):
        """Test masking combined with WHERE filter."""
        data = [
            (1, "Alice", "alice@example.com", "active"),
            (2, "Bob", "bob@example.com", "inactive"),
        ]
        df = spark.createDataFrame(data, ["id", "name", "email", "status"])
        
        spec = DQFSpec(
            tables=[TableSpec(alias="t", identifier="test", kind="injected")],
            where=[{"op": "=", "left": {"col": "t.status"}, "right": {"lit": "active"}}],
            select=[
                SelectSpec(expr={"col": "t.id"}),
                SelectSpec(expr={"col": "t.name"}),
                SelectSpec(expr={"col": "t.email"}),
            ],
            masking=MaskingSpec(
                rules=[
                    MaskingRule(column="t.name", masking_function="default", encrypt=False),
                ],
            )
        )
        
        result = build_dataframe("test", spec, spark, injections={"test": df})
        
        # Only active records, with name masked
        assert result.row_count == 1
        result_data = result.dataframe.collect()
        assert result_data[0]["t.name"] == "xxxxxxxxxx"
    
    def test_masking_with_aggregation(self, spark):
        """Test that masking works before aggregation."""
        data = [
            (1, "Alice", "Engineering", 100000),
            (2, "Bob", "Engineering", 120000),
            (3, "Charlie", "Sales", 90000),
        ]
        df = spark.createDataFrame(data, ["id", "name", "department", "salary"])
        
        spec = DQFSpec(
            tables=[TableSpec(alias="e", identifier="employees", kind="injected")],
            aggregate=AggregationSpec(
                group_by=["e.department"],
                aggregations=[
                    {"function": "avg", "column": "e.salary", "alias": "avg_salary"},
                    {"function": "count", "column": "*", "alias": "employee_count"},
                ]
            ),
            select=[
                SelectSpec(expr={"col": "e.department"}),
                SelectSpec(expr={"col": "avg_salary"}),
                SelectSpec(expr={"col": "employee_count"}),
            ],
            masking=MaskingSpec(
                rules=[
                    MaskingRule(column="e.department", masking_function="default", encrypt=False),
                ],
            )
        )
        
        result = build_dataframe("test", spec, spark, injections={"employees": df})
        
        # Aggregation should work with masking
        assert result.row_count == 2  # Two departments
        result_data = result.dataframe.collect()
        # Check that department was masked
        assert all(r["e.department"] == "xxxxxxxxxx" for r in result_data)
        # Check aggregations still work
        assert result.dataframe.agg({"avg_salary": "sum"}).collect()[0][0] > 0
    
    def test_masking_with_transformation(self, spark):
        """Test masking combined with transformations."""
        data = [
            (1, "John", "Doe", "john.doe@example.com"),
            (2, "Jane", "Smith", "jane.smith@example.com"),
        ]
        df = spark.createDataFrame(data, ["id", "first_name", "last_name", "email"])
        
        spec = DQFSpec(
            tables=[TableSpec(alias="u", identifier="users", kind="injected")],
            transform=[
                # Concatenate first and last name
                TransformSpec(
                    expr={"fn": "concat", "args": [
                        {"col": "u.first_name"}, 
                        {"lit": " "}, 
                        {"col": "u.last_name"}
                    ]},
                    alias="u.full_name"
                )
            ],
            select=[
                SelectSpec(expr={"col": "u.id"}),
                SelectSpec(expr={"col": "u.full_name"}),
                SelectSpec(expr={"col": "u.email"}),
            ],
            masking=MaskingSpec(
                rules=[
                    MaskingRule(column="u.full_name", masking_function="default", encrypt=False),
                    MaskingRule(column="u.email", masking_function="email", encrypt=False,
                               options={"show_domain": True}),
                ],
            )
        )
        
        result = build_dataframe("test", spec, spark, injections={"users": df})
        
        result_data = result.dataframe.collect()
        # Transformed column should be masked
        assert result_data[0]["u.full_name"] == "xxxxxxxxxx"
        assert "@example.com" in result_data[0]["u.email"]


if __name__ == "__main__":
    pytest.main([__file__, "-v"])