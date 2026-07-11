"""
Microsoft Fabric DQF (Data Query Framework) Library - Single File Edition
========================================================================

A comprehensive data querying and transformation library designed for Microsoft 
Fabric environments. This single-file implementation uses functional programming 
principles for composable, testable data operations.

Key Features:
- Functional composition with pure functions
- Declarative query specification via JSON/dict
- Support for complex joins, transformations, and filters
- Comprehensive aggregation support with GROUP BY and HAVING clauses
- Collection aggregations (collect_list, collect_set) from existing columns
- Conditional and filtered aggregations
- Robust type handling and validation
- Zero external dependencies (only PySpark)
- Advanced predicate evaluation with null-safe operatorsUsage:
    from fabric_dqf import build_dataframe, DQFSpec, TableSpec, AggregationSpec
    
    # Basic table selection
    spec = DQFSpec(
        tables=[TableSpec(alias="t1", identifier="default.customers", kind="table")],
        select=[{"expr": {"col": "customer_id"}, "as": "id"}]
    )
    result_df = build_dataframe("query1", spec, spark)
    
    # Complex join with transformations
    spec = DQFSpec(
        tables=[
            TableSpec(alias="c", identifier="default.customers", kind="table"),
            TableSpec(alias="o", identifier="default.orders", kind="table")
        ],
        joins=[{
            "left": "c", "right": "o", "type": "left",
            "on": [{"op": "=", "left": {"col": "c.customer_id"}, "right": {"col": "o.customer_id"}}]
        }],
        transform=[{"expr": {"fn": "coalesce", "args": [{"col": "o.amount"}, {"lit": 0}]}, "as": "order_amount"}],
        select=[{"expr": {"col": "c.customer_id"}}, {"expr": {"col": "order_amount"}}]
    )
    result_df = build_dataframe("customer_orders", spec, spark)
    
    # Aggregation with GROUP BY and collect_list
    spec = DQFSpec(
        tables=[TableSpec(alias="sales", identifier="default.sales_data", kind="table")],
        aggregate=AggregationSpec(
            group_by=["customer_id", "product_category"],
            aggregations=[
                {"function": "sum", "column": "amount", "alias": "total_amount"},
                {"function": "count", "column": "*", "alias": "transaction_count"},
                {"function": "collect_list", "column": "product_name", "alias": "products_bought"},
                {"function": "max", "column": "transaction_date", "alias": "last_purchase"}
            ],
            having={"op": ">", "left": {"col": "total_amount"}, "right": {"lit": 1000}}
        ),
        select=[
            {"expr": {"col": "customer_id"}},
            {"expr": {"col": "product_category"}}, 
            {"expr": {"col": "total_amount"}},
            {"expr": {"col": "products_bought"}}
        ]
    )
    result_df = build_dataframe("customer_summary", spec, spark)
    
    # SQL query as table source
    spec = DQFSpec(
        tables=[TableSpec(
            alias="complex_data", 
            identifier="
                SELECT c.customer_id, c.name, o.order_date, o.amount,
                       ROW_NUMBER() OVER (PARTITION BY c.customer_id ORDER BY o.order_date DESC) as rn
                FROM default.customers c
                LEFT JOIN default.orders o ON c.customer_id = o.customer_id
                WHERE c.status = 'active'
            ",
            kind="sql"
        )],
        where=[{"op": "=", "left": {"col": "complex_data.rn"}, "right": {"lit": 1}}],
        select=[
            {"expr": {"col": "complex_data.customer_id"}},
            {"expr": {"col": "complex_data.name"}},
            {"expr": {"col": "complex_data.order_date"}, "alias": "last_order_date"}
        ]
    )
    result_df = build_dataframe("latest_orders", spec, spark)

Author: DQF Functional Library
Version: 1.0.0 (Fabric Edition)
Compatible: Microsoft Fabric PySpark Runtime
"""

from typing import NamedTuple, Optional, List, Dict, Any, Union, Callable, TYPE_CHECKING, Tuple
from functools import reduce
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, lit, array, broadcast
import pyspark.sql.functions as F
import pyspark.sql.functions as F
import json
import re

if TYPE_CHECKING:
    from pyspark.sql import Column


# ============================================================================
# TYPE DEFINITIONS
# ============================================================================

# Type aliases for functional programming
DataFrameTransform = Callable[[DataFrame], DataFrame]
PredicateEvaluator = Callable[[Dict[str, Any], Dict[str, DataFrame]], 'Column']
ExpressionEvaluator = Callable[[Dict[str, Any], Dict[str, DataFrame]], 'Column']

# Core result types
class TableSpec(NamedTuple):
    """Specification for a table source."""
    alias: str
    identifier: str
    kind: str  # "table", "delta_path", "parquet", "sql", "view", "injected"
    columns: Optional[List[str]] = None
    filter_condition: Optional[Dict[str, Any]] = None
    filter_hwm_condition: Optional[Dict[str, Any]] = None
    hwm_column_name: Optional[str] = None
    hwm_current_value: Optional[str] = None

    def hwm_column_name_safe(self) -> str:
        """
        Return the HWM column name wrapped in backticks if it contains dots to handle qualified names.
        """
        if self.hwm_column_name:
            return safe_column_name(self.alias + "." + self.hwm_column_name)
        return None

    def hwm_column_name_prefixed(self) -> str:
        """
        Return the HWM column name wrapped in backticks if it contains dots to handle qualified names.
        """
        if self.hwm_column_name:
            return self.alias + "." + self.hwm_column_name
        return None

class JoinSpec(NamedTuple):
    """Specification for a join operation."""
    left: str
    right: str
    on: List[Dict[str, Any]]
    type: str = "inner"  # "inner", "left", "right", "full", "anti", "semi"
    hints: Optional[Dict[str, Any]] = None

class SelectSpec(NamedTuple):
    """Specification for a select expression."""
    expr: Dict[str, Any]
    alias: Optional[str] = None

class TransformSpec(NamedTuple):
    """Specification for a column transformation."""
    expr: Dict[str, Any]
    alias: str

class RepartitionSpec(NamedTuple):
    """Specification for repartitioning."""
    num: Optional[int] = None
    columns: Optional[List[str]] = None

class AggregationSpec(NamedTuple):
    """Specification for aggregation operations."""
    group_by: Optional[List[str]] = None
    aggregations: List[Dict[str, Any]] = []
    having: Optional[Dict[str, Any]] = None
    array_sorts: Optional[List[Dict[str, Any]]] = None
    group_by_all: Optional[bool] = None  # If True, automatically group by all non-aggregating columns

class ValidationRule(NamedTuple):
    """Specification for column validation rules."""
    column: str
    rule_type: str  # "enum", "range", "regex", "custom"
    allowed_values: Optional[List[Any]] = None
    min_value: Optional[Any] = None
    max_value: Optional[Any] = None
    pattern: Optional[str] = None
    custom_function: Optional[str] = None
    action: str = "flag"  # "flag", "filter", "replace", "fail"
    replacement_value: Optional[Any] = None

class ValidationSpec(NamedTuple):
    """Specification for data validation."""
    rules: List[ValidationRule]
    summary_mode: str = "detailed"  # "detailed", "summary", "none"
    fail_on_violations: bool = False

class LookupRule(NamedTuple):
    """Specification for MCDS lookup transformation."""
    source_system: str                   # Source system identifier (e.g., "PeopleSoft")
    source_table: str                    # Source table name (e.g., "PS_ACAD_PROG")
    source_column: str                   # Source column name (e.g., "STATUS")
    column: str                          # DataFrame column to transform (e.g., "t1.status")
    to_entity_name: str                  # Target MCDS entity name
    to_enum_name: str                    # Target MCDS enum/classifier name
    from_type: str = "string"            # Source data type: "string", "int", "double", "boolean", "date", "timestamp"
    locale: Optional[str] = None         # Optional locale (e.g., "en-CA")
    lookup_table_alias: Optional[str] = None  # Override lookup table alias for this specific transformation

class LookupSpec(NamedTuple):
    """Specification for MCDS lookup transformations."""
    lookup_table_alias: str              # Alias for lookup table from DQF tables collection
    transformations: List[LookupRule]     # List of transformations to apply
    fail_on_unmatched: bool = False      # Whether to fail if keys don't match
    effective_datetime: Optional[str] = None  # Effective datetime for temporal filtering (ISO format)

class MaskingRule(NamedTuple):
    """Specification for a single column masking rule."""
    column: str                           # Column name to mask
    masking_function: str = "default"     # Masking function to apply
    encrypt: bool = True                  # Whether to encrypt the original value
    options: Optional[Dict[str, Any]] = None  # Additional options for masking function

class MaskingSpec(NamedTuple):
    """Specification for data masking operations."""
    rules: List[MaskingRule]              # List of masking rules
    encryption_key: Optional[str] = None  # Base64-encoded encryption key
    encryption_method: str = "AES"        # Encryption method (AES, etc.)
    store_encrypted: bool = True          # Whether to store encrypted values
    encrypted_column_name: str = "encrypted_data"  # Name of struct column for encrypted data

class ExtractObjectRule(NamedTuple):
    """Specification for extracting object from DataFrame columns."""
    object_alias: str                    # Alias for the new object column
    columns: Union[List[str], List[Dict[str, str]], List[Union[str, Dict[str, str]]]] = []  # Column specs: ["col1", "col2"] or [{"column": "col1", "alias": "field1"}] or mixed (ignored when object_type="base")
    column: Optional[str] = None         # Single column name for base type extraction (used when object_type="base")
    filter_condition: Optional[Dict[str, Any]] = None  # Optional filter condition for rows to extract
    object_type: str = "struct"          # Type of object: "struct", "json", "map", "base"
    wrap_in_array: Optional[bool] = None  # If True, wrap the extracted object into an array by grouping by all other columns
    distinct: Optional[bool] = False     # If wrap_in_array is True, use collect_set (True) or collect_list (False, default)
    array_sorts: Optional[List[Dict[str, Any]]] = None  # Array sorting specification (same format as aggregate step, but for base type: {"column": null, "order": "asc|desc"})

class ExtractObjectSpec(NamedTuple):
    """Specification for extracting objects from DataFrame columns."""
    extractions: List[ExtractObjectRule]  # List of object extractions to perform

class DQFSpec(NamedTuple):
    """Complete specification for data query framework operations."""
    tables: List[TableSpec]
    joins: Optional[List[JoinSpec]] = None
    select: Optional[List[SelectSpec]] = None
    transform: Optional[List[TransformSpec]] = None
    where: Optional[List[Dict[str, Any]]] = None
    extract_objects: Optional[ExtractObjectSpec] = None
    aggregate: Optional[AggregationSpec] = None
    repartition: Optional[RepartitionSpec] = None
    limit: Optional[int] = None
    lookup: Optional[LookupSpec] = None
    masking: Optional[MaskingSpec] = None         # Data masking specification
    validation: Optional[ValidationSpec] = None
    targetTableName: Optional[str] = None
    businessKey: Optional[str] = None
    deletedFlag: Optional[str] = None
    sourceSystem: Optional[str] = None
    defaultWorkspaceId: Optional[str] = None      # Optional default workspace ID for lakehouse views
    defaultLakehouseId: Optional[str] = None      # Optional default lakehouse ID for lakehouse views

class DQFResult(NamedTuple):
    """Result of DQF operations."""
    dataframe: DataFrame
    row_count: int
    column_count: int
    execution_plan: str
    hwm_value: Optional[Dict[str, Any]] = None  # Single HWM value for the source table
    lookup_summary: Optional[Dict[str, Any]] = None  # Lookup transformation results
    masking_summary: Optional[Dict[str, Any]] = None  # Masking operation results
    validation_summary: Optional[Dict[str, Any]] = None  # Validation results
    debug_steps: Optional[List[Tuple[str, DataFrame]]] = None

# ---------------------------------------------------------------------------
# Debug recorder (no globals; per-call)
# ---------------------------------------------------------------------------
from typing import Iterable

class DebugRecorder:
    """Collects step snapshots when debug_mode=True; otherwise stays no-op."""
    __slots__ = ("enabled", "steps", "sample_n")

    def __init__(self, enabled: bool, sample_n: int = 0):
        self.enabled = bool(enabled)
        self.steps: List[Tuple[str, DataFrame]] = []
        self.sample_n = max(0, int(sample_n))

    def capture(self, step_name: str, df: Optional[DataFrame]) -> None:
        if not self.enabled or df is None:
            return
        # Store the reference to the DF (fast); avoid collecting rows by default
        self.steps.append((step_name, df))   

    def get_intermediates(self) -> List[Tuple[str, DataFrame]]:
        """Return a mapping of step names to DataFrames for all captured steps."""
        return self.steps

# ============================================================================
# INJECTION SUPPORT (External DataFrames) — concurrency-safe
# ============================================================================
# Purpose: Allow callers to inject pre-built DataFrames (e.g., created in a notebook)
# and reference them in DQF by setting TableSpec.kind="injected". This enables
# running a pipeline without reading sources from Fabric storage.
#
# Concurrency: Uses contextvars so each concurrent invocation (thread/task) sees
# its own injection mapping. Avoids global-state leakage across runs.
#
# Rollback: Replace with a module-level dict as before, or simply stop using
# kind="injected" and omit 'injections' when calling build_dataframe().

from contextlib import contextmanager
from contextvars import ContextVar, Token
from typing import Dict, Optional
from pyspark.sql import DataFrame  # noqa: F401

# Context-local mapping: alias/identifier -> DataFrame
_INJECTED_SOURCES_VAR: ContextVar[Dict[str, DataFrame]] = ContextVar(
    "_INJECTED_SOURCES_VAR",
    default={}
)

def set_injections(injections: Optional[Dict[str, DataFrame]]) -> Token[Dict[str, DataFrame]]:
    """Register injected sources by alias or identifier for the *current context*.
    Returns a reset token that can be passed to reset_injections(token).
    """
    return _INJECTED_SOURCES_VAR.set(dict(injections or {}))

def reset_injections(token: Token[Dict[str, DataFrame]]) -> None:
    """Reset the injection mapping to a previous state using the token from set_injections()."""
    _INJECTED_SOURCES_VAR.reset(token)

def clear_injections() -> None:
    """Clear all registered injected sources in the current context."""
    _INJECTED_SOURCES_VAR.set({})

def get_injections() -> Dict[str, DataFrame]:
    """Return a shallow copy of current injected mapping for the *current context*."""
    return dict(_INJECTED_SOURCES_VAR.get())

@contextmanager
def injected_sources(injections: Optional[Dict[str, DataFrame]]):
    """Context manager to temporarily register injected sources for this context."""
    token = set_injections(injections or {})
    try:
        yield
    finally:
        reset_injections(token)


# ============================================================================
# UTILITY FUNCTIONS
# ============================================================================

def safe_column_name(column_name: str) -> str:
    """
    Enclose column names in backticks if they contain dots to handle qualified names.
    
    Args:
        column_name: The column name to process
        
    Returns:
        The column name wrapped in backticks if it contains dots, otherwise unchanged
        
    Examples:
        safe_column_name("customer_id") -> "customer_id"
        safe_column_name("t1.customer_id") -> "`t1.customer_id`"
        safe_column_name("sales.order.total") -> "`sales.order.total`"
    """
    if "." in column_name:
        return f"`{column_name}`"
    return column_name


def safe_col(column_name: str) -> 'Column':
    """
    Create a PySpark Column with safe column name handling for dotted names.
    
    Args:
        column_name: The column name to create a Column for
        
    Returns:
        A PySpark Column object with proper backtick escaping for dotted names
    """
    return col(safe_column_name(column_name))


# ============================================================================
# VALIDATION FUNCTIONS
# ============================================================================

def validate_table_spec(table_spec: TableSpec) -> None:
    """Validate table specification."""

    if not table_spec.alias:
        raise ValueError("Table alias cannot be empty")
    
    if not table_spec.identifier:
        raise ValueError("Table identifier cannot be empty")
    
    if table_spec.kind not in ["table", "delta_path", "parquet", "sql", "view", "injected"]:
        raise ValueError(f"Unsupported table kind: {table_spec.kind}")
    
    # Validate HWM column exists in selected columns if both are specified
    if table_spec.hwm_column_name and table_spec.columns:
        if table_spec.hwm_column_name not in table_spec.columns:
            raise ValueError(
                f"HWM column '{table_spec.hwm_column_name}' not found in selected columns list: {table_spec.columns}. "
                f"Either add '{table_spec.hwm_column_name}' to the columns list or remove column selection to include all columns."
            )

def validate_join_spec(join_spec: JoinSpec, available_aliases: set) -> None:
    """Validate join specification."""
    if join_spec.left not in available_aliases:
        raise ValueError(f"Left alias '{join_spec.left}' not found in available tables")
    
    if join_spec.right not in available_aliases:
        raise ValueError(f"Right alias '{join_spec.right}' not found in available tables")
    
    if join_spec.type not in ["inner", "left", "right", "full", "anti", "semi"]:
        raise ValueError(f"Unsupported join type: {join_spec.type}")
    
    if not join_spec.on:
        raise ValueError("Join condition cannot be empty")

def validate_aggregation_spec(agg_spec: AggregationSpec) -> None:
    """Validate aggregation specification."""
    if not agg_spec.aggregations:
        raise ValueError("Aggregation specification must contain at least one aggregation")
    
    # Validate each aggregation expression
    for i, agg_expr in enumerate(agg_spec.aggregations):
        if not isinstance(agg_expr, dict):
            raise ValueError(f"Aggregation {i} must be a dictionary")
        
        if "function" not in agg_expr:
            raise ValueError(f"Aggregation {i} must specify a 'function'")
        
        if "column" not in agg_expr:
            raise ValueError(f"Aggregation {i} must specify a 'column'")
        
        # Validate function name
        function_name = agg_expr["function"].lower()
        supported_functions = {
            "sum", "avg", "mean", "min", "max", "count", "first", "last",
            "collect_list", "collect_set", "array_agg", "stddev", "stddev_pop", 
            "stddev_samp", "variance", "var_pop", "var_samp", "approx_count_distinct",
            "countdistinct", "count_distinct"
        }
        
        if function_name not in supported_functions and not hasattr(F, function_name):
            raise ValueError(f"Unsupported aggregation function: {function_name}")
        
        # Validate column specification
        column_spec = agg_expr["column"]
        if not isinstance(column_spec, (str, dict)):
            raise ValueError(f"Aggregation {i} column must be a string or expression dictionary")
        
        # Validate distinct flag if present
        if "distinct" in agg_expr and not isinstance(agg_expr["distinct"], bool):
            raise ValueError(f"Aggregation {i} 'distinct' must be a boolean")
    
    # Validate group_by if present
    if agg_spec.group_by is not None:
        if not isinstance(agg_spec.group_by, list):
            raise ValueError("group_by must be a list of column names")
        
        if not agg_spec.group_by:
            raise ValueError("group_by cannot be an empty list")
        
        for col_name in agg_spec.group_by:
            if not isinstance(col_name, str):
                raise ValueError(f"group_by column names must be strings, got: {type(col_name)}")

def validate_dqf_spec(spec: DQFSpec) -> None:
    """Validate complete DQF specification."""
    if not spec.tables:
        raise ValueError("At least one table must be specified")
    
    # Validate each table
    for table_spec in spec.tables:
        validate_table_spec(table_spec)
    
    # Check for duplicate aliases
    aliases = [t.alias for t in spec.tables]
    if len(aliases) != len(set(aliases)):
        raise ValueError("Duplicate table aliases found")
    
    # Validate joins if present
    if spec.joins:
        available_aliases = set(aliases)
        for join_spec in spec.joins:
            validate_join_spec(join_spec, available_aliases)
    
    # Validate aggregation if present
    if spec.aggregate:
        validate_aggregation_spec(spec.aggregate)
    
    # Validate HWM configuration - only one table can have HWM configured
    hwm_tables = [t for t in spec.tables if t.hwm_column_name is not None]
    if len(hwm_tables) > 1:
        hwm_aliases = [t.alias for t in hwm_tables]
        raise ValueError(
            f"Only one table can have HWM configuration in a query. "
            f"Found HWM configured for tables: {hwm_aliases}. "
            f"For incremental loads, use a single source table with HWM."
        )


# ============================================================================
# EXPRESSION EVALUATION
# ============================================================================

def create_literal_expression(value: Any) -> 'Column':
    """
    Convert a Python value into a Spark Column literal.
    Special case: if the value is a Python list, it becomes a Spark array literal.
    """
    if isinstance(value, list):
        return array(*[lit(x) for x in value])
    return lit(value)

def resolve_expression(expr: Dict[str, Any], aliased_dfs: Dict[str, DataFrame]) -> 'Column':
    """
    Convert an expression AST into a Spark Column.
    
    Supported expression types:
    - {"col": "column_name"} or {"col": "alias.column_name"}
    - {"lit": value}
    - {"cast": {"expr": inner_expr, "dataType": "type"}}
    - {"fn": "function_name", "args": [expr1, expr2, ...]}
    - {"expr": inner_expr} (wrapper support)
    """
    # Handle expr wrapper (e.g., {"expr": {"fn": "when", "args": [...]}})
    if "expr" in expr and len(expr) == 1:
        return resolve_expression(expr["expr"], aliased_dfs)
    
    if "col" in expr:
        # Use the safe column name helper for all column references
        column_name = expr["col"]
        
        # Check if this is a struct field access (e.g., "table.struct_col.field" or "table.struct_col.nested_struct.field")
        if "." in column_name:
            parts = column_name.split(".")
            if len(parts) >= 3:
                # For struct field access, we need to find the correct base column
                # Check available DataFrames and their schemas to determine the right split point
                
                for split_point in range(2, len(parts)):  # Start from position 2 (minimum for table.column)
                    base_col_name = ".".join(parts[:split_point])
                    field_path = parts[split_point:]
                    
                    # Check if this base column exists in any of the available DataFrames
                    base_exists = False
                    for df in aliased_dfs.values():
                        if base_col_name in df.columns:
                            base_exists = True
                            break
                    
                    if base_exists:
                        # Base column exists, try to create struct field access
                        try:
                            base_column = col(f"`{base_col_name}`") if "." in base_col_name else col(base_col_name)
                            
                            # Apply getField for each field in the path
                            result_column = base_column
                            for field_name in field_path:
                                result_column = result_column.getField(field_name)
                            
                            return result_column
                        except Exception:
                            # If struct field access construction failed, continue to next split point
                            continue
                
                # If no struct field access worked, might be a regular qualified column
                if len(parts) == 2:
                    return safe_col(column_name)
                    
                # If we exhausted all split points without success, raise an error
                raise ValueError(
                    f"Cannot resolve struct field access: '{column_name}'. "
                    f"Available DataFrames: {list(aliased_dfs.keys())}. "
                    f"Available columns: {[df.columns for df in aliased_dfs.values()]}"
                )
        
        return safe_col(column_name)
    
    if "lit" in expr:
        return create_literal_expression(expr["lit"])
    
    if "cast" in expr:
        # Handle direct cast expression: {"cast": {"expr": {...}, "dataType": "type"}}
        cast_spec = expr["cast"]
        if "expr" not in cast_spec or "dataType" not in cast_spec:
            raise ValueError("cast expression requires 'expr' and 'dataType' fields")
        
        # Resolve the inner expression
        inner_expr = resolve_expression(cast_spec["expr"], aliased_dfs)
        data_type = cast_spec["dataType"]
        
        # Perform the cast
        return inner_expr.cast(data_type)
    
    if "fn" in expr:
        fn_name = expr["fn"].lower()
        raw_args = expr.get("args", [])
        
        # Handle special functions that cannot be called generically
        if fn_name == "broadcast":
            # Broadcast is not a column function, it's for DataFrames
            raise ValueError("broadcast should be applied at the DataFrame level, not as a column function")
        
        # Generic function argument processing
        def process_function_args(fn_name: str, raw_args: List[Dict[str, Any]]) -> List[Any]:
            """
            Process function arguments based on function requirements.
            For most functions, resolve all args to Columns.
            For special functions, handle literal values appropriately.
            """
            # Define which arguments should remain as literals for specific functions
            literal_arg_positions = {
                "cast": {1},           # Second argument (data_type) should be literal
                "concat_ws": {0},      # First argument (separator) should be literal
                "date_format": {1},    # Second argument (format) should be literal
                "format_string": {0},  # First argument (format) should be literal
                "format_number": {1},  # Second argument (d/decimals) should be literal
                "regexp_replace": {1, 2},  # pattern and replacement should be literals
                "regexp_extract": {1, 2},  # pattern and idx should be literals
                "substring": {1, 2},   # pos and len should be literals
                "substr": {1, 2},      # pos and len should be literals
                "date_add": {1},       # days should be literal
                "date_sub": {1},       # days should be literal
                "add_months": {1},     # months should be literal
                "split": {1},          # pattern should be literal
                "trim": {1},           # trim_str should be literal (optional)
                "ltrim": {1},          # trim_str should be literal (optional)
                "rtrim": {1},          # trim_str should be literal (optional)
                "round": {1},          # scale should be literal
                "bround": {1},         # scale should be literal
            }

            # Define which arguments should be treated as predicates (conditions)
            predicate_arg_positions = {
                "when": {0},  # First argument to when is always a condition/predicate
            }

            literal_positions = literal_arg_positions.get(fn_name, set())
            predicate_positions = predicate_arg_positions.get(fn_name, set())
            processed_args = []

            for i, arg in enumerate(raw_args):
                if i in literal_positions:
                    # This argument should remain as a literal value
                    if "lit" in arg:
                        processed_args.append(arg["lit"])
                    else:
                        # Fallback to resolved expression
                        processed_args.append(resolve_expression(arg, aliased_dfs))
                elif i in predicate_positions:
                    # This argument should be treated as a predicate/condition
                    if isinstance(arg, dict) and "op" in arg:
                        processed_args.append(evaluate_predicate(arg, aliased_dfs))
                    else:
                        # Fallback to resolved expression
                        processed_args.append(resolve_expression(arg, aliased_dfs))
                else:
                    # Normal case: resolve to Column
                    processed_args.append(resolve_expression(arg, aliased_dfs))

            return processed_args
        
        # Process arguments
        args = process_function_args(fn_name, raw_args)
        
        # Handle special case for when-otherwise pattern
        if fn_name == "when" and len(args) == 3:
            # when(condition, true_value, false_value) -> when(condition, true_value).otherwise(false_value)
            raw_condition, raw_true_value, raw_false_value = raw_args
            
            # The condition should be evaluated as a predicate, not an expression
            if isinstance(raw_condition, dict) and "op" in raw_condition:
                condition = evaluate_predicate(raw_condition, aliased_dfs)
            else:
                condition = resolve_expression(raw_condition, aliased_dfs)
            
            # True and false values are expressions
            true_value = resolve_expression(raw_true_value, aliased_dfs)
            false_value = resolve_expression(raw_false_value, aliased_dfs)
            
            from pyspark.sql.functions import when
            return when(condition, true_value).otherwise(false_value)
        
        # Handle method-style functions that need special calling patterns
        if fn_name == "cast":
            if len(args) != 2:
                raise ValueError("cast function requires exactly 2 arguments: column and data_type")
            column_expr, data_type = args
            return column_expr.cast(data_type)
        
        # Handle comparison operators
        if fn_name in ["=", "==", "!=", ">", ">=", "<", "<="]:
            if len(args) != 2:
                raise ValueError(f"Comparison operator '{fn_name}' requires exactly 2 arguments")
            left, right = args
            if fn_name in ["=", "=="]:
                return left == right
            elif fn_name == "!=":
                return left != right
            elif fn_name == ">":
                return left > right
            elif fn_name == ">=":
                return left >= right
            elif fn_name == "<":
                return left < right
            elif fn_name == "<=":
                return left <= right
        
        # Handle arithmetic operators
        if fn_name in ["+", "-", "*", "/", "%"]:
            if len(args) != 2:
                raise ValueError(f"Arithmetic operator '{fn_name}' requires exactly 2 arguments")
            left, right = args
            if fn_name == "+":
                return left + right
            elif fn_name == "-":
                return left - right
            elif fn_name == "*":
                return left * right
            elif fn_name == "/":
                return left / right
            elif fn_name == "%":
                return left % right
        
        # Get function from pyspark.sql.functions
        if hasattr(F, fn_name):
            fn = getattr(F, fn_name)
            return fn(*args)
        else:
            raise ValueError(f"Unsupported function: {fn_name}")
    
    # Handle predicate expressions (for creating boolean columns)
    if "op" in expr:
        # This is a predicate expression, delegate to evaluate_predicate
        return evaluate_predicate(expr, aliased_dfs)
    
    raise ValueError(f"Unsupported expression: {expr}")

def evaluate_predicate(predicate: Dict[str, Any], aliased_dfs: Dict[str, DataFrame]) -> 'Column':
    """
    Convert a predicate AST into a boolean Spark Column.
    
    Supported operations:
    - {"op": "=", "left": expr, "right": expr, "null_safe": bool}
    - {"op": "!=", "left": expr, "right": expr}
    - {"op": ">", "left": expr, "right": expr}
    - {"op": ">=", "left": expr, "right": expr}
    - {"op": "<", "left": expr, "right": expr}
    - {"op": "<=", "left": expr, "right": expr}
    - {"op": "in", "left": expr, "right": expr}
    - {"op": "like", "left": expr, "right": expr}
    - {"op": "is_null", "left": expr}
    - {"op": "is_not_null", "left": expr}
    - {"op": "starts_with", "left": expr, "right": expr}
    - {"op": "and", "left": predicate, "right": predicate}
    - {"op": "or", "left": predicate, "right": predicate}
    - {"op": "not", "expr": predicate}
    """
    op = predicate["op"].lower()
    
    # Logical operators
    if op == "and":
        left_pred = evaluate_predicate(predicate["left"], aliased_dfs)
        right_pred = evaluate_predicate(predicate["right"], aliased_dfs)
        return left_pred & right_pred
    
    if op == "or":
        left_pred = evaluate_predicate(predicate["left"], aliased_dfs)
        right_pred = evaluate_predicate(predicate["right"], aliased_dfs)
        return left_pred | right_pred
    
    if op == "not":
        expr_pred = evaluate_predicate(predicate["expr"], aliased_dfs)
        return ~expr_pred
    
    # Comparison operators
    left = resolve_expression(predicate["left"], aliased_dfs)
    
    # Unary operators
    if op == "is_null":
        return left.isNull()
    if op == "is_not_null":
        return left.isNotNull()
    
    # Binary operators
    if "right" not in predicate:
        raise ValueError(f"Binary operator '{op}' requires 'right' operand")
    
    right = resolve_expression(predicate["right"], aliased_dfs)
    
    if op == "=":
        return left.eqNullSafe(right) if predicate.get("null_safe") else (left == right)
    if op == "!=":
        return left != right
    if op == ">":
        return left > right
    if op == ">=":
        return left >= right
    if op == "<":
        return left < right
    if op == "<=":
        return left <= right
    if op == "like":
        if "lit" not in predicate["right"]:
            raise ValueError("LIKE operator requires literal pattern")
        return left.like(predicate["right"]["lit"])
    if op == "starts_with":
        if "lit" not in predicate["right"]:
            raise ValueError("STARTS_WITH operator requires literal pattern")
        return left.startswith(predicate["right"]["lit"])
    
    # IN operator - special handling
    if op == "in":
        right_expr = predicate["right"]
        if "lit" in right_expr and isinstance(right_expr["lit"], (list, tuple, set)):
            # IN with literal list
            return left.isin(*right_expr["lit"])
        else:
            # IN with array column
            return F.array_contains(right, left)
    
    raise ValueError(f"Unsupported predicate operator: {op}")


# ============================================================================
# DATAFRAME TRANSFORMATION FUNCTIONS
# ============================================================================

def load_table_source(table_spec: TableSpec, spark: SparkSession, 
                     workspace_id: Optional[str] = None, 
                     lakehouse_id: Optional[str] = None) -> DataFrame:
    """Load a single table source based on specification.
    
    Args:
        table_spec: Table specification
        spark: SparkSession instance
        workspace_id: Optional workspace ID for lakehouse views
        lakehouse_id: Optional lakehouse ID for lakehouse views
    """
    validate_table_spec(table_spec)
    
    if table_spec.kind == "injected":
        injections = get_injections()
        key_candidates = [table_spec.alias, table_spec.identifier]
        df = next((injections[k] for k in key_candidates if k in injections), None)
        if df is None:
            raise ValueError(
                f"No injected DataFrame found for alias/identifier {key_candidates}. "
                f"Provide via build_dataframe(..., injections={{...}}) or set_injections()."
            )
        # Defensive copy: detach from caller's cached state
        df = df.select(*df.columns)
    elif table_spec.kind == "table":
        df = spark.table(table_spec.identifier)
    elif table_spec.kind == "delta_path":
        df = spark.read.format("delta").load(table_spec.identifier)
    elif table_spec.kind == "parquet":
        df = spark.read.format("parquet").load(table_spec.identifier)
    elif table_spec.kind == "sql":
        df = spark.sql(table_spec.identifier)
    elif table_spec.kind == "view":
        # Load data from lakehouse view using synapsesql
        # Use workspace_id and lakehouse_id if provided
        reader = spark.read
        if workspace_id:
            reader = reader.option("workspaceId", workspace_id)
        if lakehouse_id:
            reader = reader.option("lakehouseId", lakehouse_id)
        df = reader.synapsesql(table_spec.identifier)
    else:
        raise ValueError(f"Unsupported table kind: {table_spec.kind}")
    
    # Apply column selection if specified
    if table_spec.columns:
        available_columns = df.columns
        missing_columns = set(table_spec.columns) - set(available_columns)
        if missing_columns:
            raise ValueError(f"Columns not found in {table_spec.identifier}: {missing_columns}")
        df = df.select(*table_spec.columns)
    
    # Validate HWM column exists in DataFrame if HWM is specified
    if table_spec.hwm_column_name:
        if table_spec.hwm_column_name not in df.columns:
            raise ValueError(
                f"HWM column '{table_spec.hwm_column_name}' not found in table '{table_spec.identifier}'. "
                f"Available columns: {df.columns}"
            )
    
    # Apply incremental load filter (HWM) if specified
    if table_spec.hwm_column_name and table_spec.hwm_current_value:
        hwm_filter = safe_col(table_spec.hwm_column_name) > lit(table_spec.hwm_current_value)
        df = df.filter(hwm_filter)
    
    return df

def apply_table_filter(df: DataFrame, filter_condition: Optional[Dict[str, Any]], 
                      aliased_dfs: Dict[str, DataFrame]) -> DataFrame:
    """Apply filter condition to a DataFrame."""
    if filter_condition:
        condition = evaluate_predicate(filter_condition, aliased_dfs)
        return df.filter(condition)
    return df

def apply_join(base_df: DataFrame, right_df: DataFrame, join_spec: JoinSpec,
               aliased_dfs: Dict[str, DataFrame]) -> DataFrame:
    """Apply a single join operation."""

    # Apply broadcast hint if specified
    if join_spec.hints and join_spec.hints.get("broadcast_right"):
        right_df = broadcast(right_df)
    
    # Build join condition
    join_condition = None
    for predicate in join_spec.on:
        condition = evaluate_predicate(predicate, aliased_dfs)
        join_condition = condition if join_condition is None else (join_condition & condition)
    
    return base_df.join(right_df, on=join_condition, how=join_spec.type)

def apply_transformations(df: DataFrame, transform_specs: List[TransformSpec],
                         aliased_dfs: Dict[str, DataFrame]) -> DataFrame:
    """Apply column transformations to DataFrame."""
    for transform_spec in transform_specs:
        col_expr = resolve_expression(transform_spec.expr, aliased_dfs)
        df = df.withColumn(transform_spec.alias, col_expr)
        # Update current reference after each transformation so subsequent transformations can reference it
        aliased_dfs["current"] = df
    return df

def apply_extract_objects(df: DataFrame, extract_spec: ExtractObjectSpec,
                         aliased_dfs: Dict[str, DataFrame]) -> DataFrame:
    """
    Apply object extraction operations to DataFrame.
    
    Creates struct, JSON, map objects, or arrays from specified columns in the current DataFrame.
    This allows you to collect related columns into structured objects with custom field names,
    or into arrays of primitive values.
    
    This function is typically called after the SELECT step in the pipeline, so it operates
    on the final selected columns. After extraction, the original columns that were extracted
    are removed from the DataFrame, leaving only the object columns and any non-extracted columns.
    
    Optionally, extracted objects can be wrapped into arrays by setting `wrap_in_array=True`.
    When enabled, the function groups by all columns except the object column and aggregates
    the object column using collect_list (default) or collect_set (if distinct=True).
    Array sorting can be applied using the same format as the aggregate step.
    
    Note: Struct field accesses (e.g., "struct_col.field") do not cause the struct column
    to be removed, as we cannot determine if all fields have been extracted.
    
    Args:
        df: Input DataFrame (typically after SELECT step)
        extract_spec: Object extraction specification
        aliased_dfs: Dictionary of table aliases to DataFrames
    
    Returns:
        DataFrame with new object columns added and original extracted columns removed.
        If wrap_in_array=True, object columns will be arrays instead of single objects.
    
    Column Specification Formats:
        For struct/json/map types:
            Simple format: ["col1", "col2", "col3"]
            Aliased format: [{"column": "col1", "alias": "field1"}, {"column": "col2", "alias": "field2"}]
            Mixed format: ["col1", {"column": "col2", "alias": "custom_name"}, "col3"]
        For base type:
            Use "column" attribute (singular) to specify a single column name
            "columns" attribute is ignored for base type
    
    Object Types:
        - "struct": Creates a struct object with named fields (aliases are used as field names)
        - "json": Creates a JSON string representation of a struct
        - "map": Creates a map object with aliases as keys
        - "array": Creates an array of primitive values (aliases are ignored, values in order specified)
    
    Array Wrapping:
        When wrap_in_array=True:
        - Groups by all columns except the object column
        - Aggregates the object column using collect_list (default) or collect_set (if distinct=True)
        - Automatically filters out null elements from the resulting arrays
        - Applies array sorting if array_sorts is specified (same format as aggregate step)
    """
    result_df = df
    # Track columns to remove (only direct columns, not struct field accesses)
    columns_to_remove = set()
    
    for extraction_rule in extract_spec.extractions:
        # Handle base type differently - uses "column" (singular) instead of "columns"
        if extraction_rule.object_type.lower() == "base":
            # For base type, skip column normalization and go directly to extraction
            # The column validation and removal will be handled in the base type block
            pass
        else:
            # Normalize column specifications to consistent format for struct/json/map types
            normalized_columns = []
            for col_spec in extraction_rule.columns:
                if isinstance(col_spec, str):
                    # Simple string format: use column name as both source and alias
                    normalized_columns.append({
                        "column": col_spec,
                        "alias": col_spec.split('.')[-1]  # Use simple name for alias
                    })
                elif isinstance(col_spec, dict) and "column" in col_spec:
                    # Dictionary format with explicit alias
                    normalized_columns.append({
                        "column": col_spec["column"],
                        "alias": col_spec.get("alias", col_spec["column"].split('.')[-1])
                    })
                else:
                    raise ValueError(
                        f"Invalid column specification for object '{extraction_rule.object_alias}': {col_spec}. "
                        f"Expected string or dict with 'column' key."
                    )
            
            # Verify all specified columns exist in the current DataFrame or can be resolved as struct fields
            source_columns = [col_spec["column"] for col_spec in normalized_columns]
            missing_columns = []
            
            for source_col in source_columns:
                # Check if it's a direct column or a struct field access
                if source_col in result_df.columns:
                    # Direct column exists - mark it for removal
                    columns_to_remove.add(source_col)
                    continue
                elif "." in source_col:
                    # Might be struct field access like "u.profile.account_id"
                    parts = source_col.split(".")
                    if len(parts) >= 2:
                        # Check if the base column exists as a struct
                        base_col = ".".join(parts[:-1])  # e.g., "u.profile"
                        if base_col in result_df.columns:
                            # Base struct column exists, assume field access is valid
                            # Note: We don't remove struct columns when extracting fields from them
                            # because we can't easily determine if all fields are extracted
                            continue
                        else:
                            # Check if even deeper nesting exists
                            found = False
                            for i in range(len(parts) - 1, 0, -1):
                                potential_base = ".".join(parts[:i])
                                if potential_base in result_df.columns:
                                    found = True
                                    break
                            if not found:
                                missing_columns.append(source_col)
                    else:
                        missing_columns.append(source_col)
                else:
                    missing_columns.append(source_col)
                    
            if missing_columns:
                raise ValueError(
                    f"Columns not found in current DataFrame for object '{extraction_rule.object_alias}': "
                    f"{set(missing_columns)}. Available columns: {result_df.columns}"
                )
        
        # Apply optional filter condition if specified
        target_df = result_df
        if extraction_rule.filter_condition:
            filter_predicate = evaluate_predicate(extraction_rule.filter_condition, aliased_dfs)
            target_df = result_df.filter(filter_predicate)
        
        # Create object based on the specified type
        if extraction_rule.object_type.lower() == "struct":
            # Create struct object from specified columns with custom aliases
            struct_fields = []
            for col_spec in normalized_columns:
                source_col = col_spec["column"]
                field_alias = col_spec["alias"]
                
                # Use resolve_expression to handle struct field access properly
                col_expr = resolve_expression({"col": source_col}, aliased_dfs)
                struct_fields.append(col_expr.alias(field_alias))
            
            object_expr = F.struct(*struct_fields).alias(extraction_rule.object_alias)
            result_df = result_df.withColumn(extraction_rule.object_alias, object_expr)
            
        elif extraction_rule.object_type.lower() == "json":
            # Create JSON string from specified columns with custom aliases
            struct_fields = []
            for col_spec in normalized_columns:
                source_col = col_spec["column"]
                field_alias = col_spec["alias"]
                
                # Use resolve_expression to handle struct field access properly
                col_expr = resolve_expression({"col": source_col}, aliased_dfs)
                struct_fields.append(col_expr.alias(field_alias))
            
            # First create struct, then convert to JSON
            struct_expr = F.struct(*struct_fields)
            json_expr = F.to_json(struct_expr).alias(extraction_rule.object_alias)
            result_df = result_df.withColumn(extraction_rule.object_alias, json_expr)
            
        elif extraction_rule.object_type.lower() == "map":
            # Create map object with custom key names from aliases
            # Each column specification becomes a key-value pair where:
            # - The alias (or simplified column name) becomes the key (string literal)
            # - The column value becomes the map value
            
            map_fields = []
            for col_spec in normalized_columns:
                # Use the alias as the map key (string literal)
                key_name = col_spec["alias"]
                
                # Use resolve_expression to handle struct field access properly
                # Add key-value pair: [key_name_literal, column_value]
                col_expr = resolve_expression({"col": col_spec['column']}, aliased_dfs)
                map_fields.extend([lit(key_name), col_expr])
            
            map_expr = F.create_map(*map_fields).alias(extraction_rule.object_alias)
            result_df = result_df.withColumn(extraction_rule.object_alias, map_expr)
            
        elif extraction_rule.object_type.lower() == "base":
            # Extract a single column as base type (creates array with single value per row)
            # When wrap_in_array=True, this will be flattened to a simple array
            if not extraction_rule.column:
                raise ValueError(
                    f"Object type 'base' requires 'column' attribute to be specified for object '{extraction_rule.object_alias}'"
                )
            
            # Verify the column exists
            source_col = extraction_rule.column
            if source_col not in result_df.columns:
                # Check if it's a struct field access
                if "." in source_col:
                    parts = source_col.split(".")
                    if len(parts) >= 2:
                        base_col = ".".join(parts[:-1])
                        if base_col not in result_df.columns:
                            raise ValueError(
                                f"Column '{source_col}' not found in DataFrame for base type extraction. "
                                f"Available columns: {result_df.columns}"
                            )
                else:
                    raise ValueError(
                        f"Column '{source_col}' not found in DataFrame for base type extraction. "
                        f"Available columns: {result_df.columns}"
                    )
            
            # Mark column for removal (unless object_alias equals source_col, in which case we're replacing it)
            if source_col != extraction_rule.object_alias:
                columns_to_remove.add(source_col)
            
            # Create array with single value (will be flattened when wrap_in_array=True)
            col_expr = resolve_expression({"col": source_col}, aliased_dfs)
            # For base type, we create an array with a single element per row
            # When wrap_in_array=True, this will be collected and flattened
            array_expr = F.array(col_expr).alias(extraction_rule.object_alias)
            result_df = result_df.withColumn(extraction_rule.object_alias, array_expr)
            
        else:
            raise ValueError(
                f"Unsupported object type '{extraction_rule.object_type}' for object '{extraction_rule.object_alias}'. "
                f"Supported types: struct, json, map, base"
            )
        
        # Update current reference after each extraction so subsequent operations can reference the new object
        update_current_reference(aliased_dfs, result_df)
    
    # Remove all extracted columns from the DataFrame
    if columns_to_remove:
        # Get all columns to keep (all columns except those being removed)
        columns_to_keep = [safe_col(col) for col in result_df.columns if col not in columns_to_remove]
        result_df = result_df.select(*columns_to_keep)
        # Update current reference after removing columns
        update_current_reference(aliased_dfs, result_df)
    
    # Apply array wrapping for extractions that require it
    # First, collect all extraction rules that need wrapping
    wrapping_rules = [
        extraction_rule 
        for extraction_rule in extract_spec.extractions 
        if extraction_rule.wrap_in_array is True
    ]
    
    if wrapping_rules:
        # Collect all object aliases that need wrapping
        wrapped_object_aliases = {rule.object_alias for rule in wrapping_rules}
        
        # Verify all object columns exist
        for rule in wrapping_rules:
            if rule.object_alias not in result_df.columns:
                raise ValueError(
                    f"Object column '{rule.object_alias}' not found in DataFrame for array wrapping. "
                    f"Available columns: {result_df.columns}"
                )
        
        # Get all columns except ALL wrapped object columns for grouping
        # Grouping must be done by all columns that are not in any ExtractObjectRule
        all_columns = set(result_df.columns)
        group_by_columns = sorted(all_columns - wrapped_object_aliases)
        
        if group_by_columns:
            # Group by all columns except ALL wrapped object columns
            group_by_cols = [safe_col(col) for col in group_by_columns]
            
            # Build aggregation expressions for all wrapped objects
            agg_expressions = []
            base_type_objects = []  # Track which objects need flattening
            
            for rule in wrapping_rules:
                object_alias = rule.object_alias
                object_col = safe_col(object_alias)
                is_base_type = rule.object_type.lower() == "base"
                
                if is_base_type:
                    base_type_objects.append(object_alias)
                
                # Use collect_set if distinct is True, otherwise collect_list
                # Note: We'll filter out nulls after collection
                if rule.distinct is True:
                    agg_expr = F.collect_set(object_col).alias(object_alias)
                else:
                    agg_expr = F.collect_list(object_col).alias(object_alias)
                
                agg_expressions.append(agg_expr)
            
            # Perform single aggregation for all wrapped objects
            result_df = result_df.groupBy(*group_by_cols).agg(*agg_expressions)
            
            # Filter out null elements from all collected arrays
            for rule in wrapping_rules:
                result_df = filter_nulls_from_array(result_df, rule.object_alias)
            
            # For base type objects, flatten the array of arrays into a simple array
            for object_alias in base_type_objects:
                # Flatten array of arrays: [[val1], [val2], [val3]] -> [val1, val2, val3]
                result_df = result_df.withColumn(object_alias, F.flatten(safe_col(object_alias)))
                # Filter out nulls again after flattening (in case any nulls remain)
                result_df = filter_nulls_from_array(result_df, object_alias)
            
            # Apply array sorting for each wrapped object
            for rule in wrapping_rules:
                if rule.array_sorts:
                    object_alias = rule.object_alias
                    is_base_type = rule.object_type.lower() == "base"
                    
                    # Find the sort spec for this object column
                    for sort_spec in rule.array_sorts:
                        # For base type, column is null; for other types, match by column name
                        if is_base_type and sort_spec.get("column") is None:
                            # Base type: sort_spec has {"column": null, "order": "asc|desc"}
                            result_df = apply_base_type_array_sort(result_df, object_alias, sort_spec)
                            break
                        else:
                            # For struct/json/map types, match by column name
                            if sort_spec.get("column") == object_alias:
                                result_df = apply_array_sorts(result_df, [sort_spec])
                                break
        else:
            # No columns to group by - perform global aggregation for all wrapped objects
            agg_expressions = []
            base_type_objects = []  # Track which objects need flattening
            
            for rule in wrapping_rules:
                object_alias = rule.object_alias
                object_col = safe_col(object_alias)
                is_base_type = rule.object_type.lower() == "base"
                
                if is_base_type:
                    base_type_objects.append(object_alias)
                
                if rule.distinct is True:
                    agg_expr = F.collect_set(object_col).alias(object_alias)
                else:
                    agg_expr = F.collect_list(object_col).alias(object_alias)
                
                agg_expressions.append(agg_expr)
            
            # Perform global aggregation for all wrapped objects
            result_df = result_df.agg(*agg_expressions)
            
            # Filter out null elements from all collected arrays
            for rule in wrapping_rules:
                result_df = filter_nulls_from_array(result_df, rule.object_alias)
            
            # For base type objects, flatten the array of arrays into a simple array
            for object_alias in base_type_objects:
                result_df = result_df.withColumn(object_alias, F.flatten(safe_col(object_alias)))
                # Filter out nulls again after flattening (in case any nulls remain)
                result_df = filter_nulls_from_array(result_df, object_alias)
            
            # Apply array sorting for each wrapped object
            for rule in wrapping_rules:
                if rule.array_sorts:
                    object_alias = rule.object_alias
                    is_base_type = rule.object_type.lower() == "base"
                    
                    for sort_spec in rule.array_sorts:
                        # For base type, column is null; for other types, match by column name
                        if is_base_type:
                            # Base type: sort_spec has {"column": null, "order": "asc|desc"}
                            if sort_spec.get("column") is None:
                                order = sort_spec.get("order", "asc").lower()
                                if order == "desc":
                                    result_df = result_df.withColumn(
                                        object_alias,
                                        F.sort_array(safe_col(object_alias), asc=False)
                                    )
                                else:
                                    result_df = result_df.withColumn(
                                        object_alias,
                                        F.sort_array(safe_col(object_alias), asc=True)
                                    )
                                break
                        else:
                            # For struct/json/map types, match by column name
                            if sort_spec.get("column") == object_alias:
                                result_df = apply_array_sorts(result_df, [sort_spec])
                                break
        
        # Update current reference after wrapping
        update_current_reference(aliased_dfs, result_df)
    
    return result_df

def apply_selections(df: DataFrame, select_specs: List[SelectSpec],
                    aliased_dfs: Dict[str, DataFrame]) -> DataFrame:
    """Apply column selections to DataFrame."""
    select_columns = []
    for select_spec in select_specs:
        col_expr = resolve_expression(select_spec.expr, aliased_dfs)
        if select_spec.alias:
            col_expr = col_expr.alias(select_spec.alias)
        select_columns.append(col_expr)
    
    return df.select(*select_columns)

def apply_where_conditions(df: DataFrame, where_conditions: List[Dict[str, Any]],
                          aliased_dfs: Dict[str, DataFrame]) -> DataFrame:
    """Apply WHERE conditions to DataFrame."""
    for condition in where_conditions:
        predicate = evaluate_predicate(condition, aliased_dfs)
        df = df.filter(predicate)
    return df

def apply_repartition(df: DataFrame, repartition_spec: RepartitionSpec) -> DataFrame:
    """Apply repartitioning to DataFrame."""
    if repartition_spec.columns:
        # Use safe column name helper for all column references
        partition_cols = [safe_col(c) for c in repartition_spec.columns]
        if repartition_spec.num:
            return df.repartition(repartition_spec.num, *partition_cols)
        else:
            return df.repartition(*partition_cols)
    elif repartition_spec.num:
        return df.repartition(repartition_spec.num)
    return df

def apply_base_type_array_sort(df: DataFrame, object_alias: str, sort_spec: Dict[str, Any]) -> DataFrame:
    """
    Apply sorting to a base type array column.
    
    Args:
        df: Input DataFrame
        object_alias: Name of the array column to sort
        sort_spec: Sort specification with "order" key ("asc" or "desc")
    
    Returns:
        DataFrame with sorted array column
    """
    if sort_spec.get("column") is not None:
        return df  # Not a base type sort spec
    
    order = sort_spec.get("order", "asc").lower()
    asc_order = order != "desc"
    
    return df.withColumn(
        object_alias,
        F.sort_array(safe_col(object_alias), asc=asc_order)
    )

def resolve_aggregation_expression(agg_expr: Dict[str, Any], aliased_dfs: Dict[str, DataFrame]) -> 'Column':
    """
    Resolve aggregation expression to Spark Column.
    
    Args:
        agg_expr: Aggregation expression specification
        aliased_dfs: Dictionary of table aliases to DataFrames
    
    Returns:
        Spark Column representing the aggregation
    
    Supported aggregation format:
    {
        "function": "sum|count|max|min|avg|collect_list|collect_set|...",
        "column": "column_name" or expression_dict,
        "alias": "result_column_name",
        "distinct": False,  # Optional
        "filter": {...}     # Optional filter condition
    }
    """
    function_name = agg_expr["function"].lower()
    
    # Resolve the column/expression to aggregate
    if isinstance(agg_expr["column"], str):
        if agg_expr["column"] == "*":
            # Special case for count(*)
            agg_column = lit(1)
        else:
            # Use safe column name helper for column references
            column_name = agg_expr["column"]
            agg_column = safe_col(column_name)
    else:
        # Complex expression
        agg_column = resolve_expression(agg_expr["column"], aliased_dfs)
    
    # Check if DISTINCT is specified (will be handled per-function below)
    is_distinct = agg_expr.get("distinct", False)
    
    # Apply filter condition if specified (filtered aggregation)
    if "filter" in agg_expr:
        filter_condition = evaluate_predicate(agg_expr["filter"], aliased_dfs)
        agg_column = F.when(filter_condition, agg_column)
    
    # Apply aggregation function with DISTINCT handling
    if function_name == "count":
        if agg_expr["column"] == "*":
            result_col = F.count(lit(1))
        elif is_distinct:
            result_col = F.countDistinct(agg_column)
        else:
            result_col = F.count(agg_column)
    elif function_name == "sum":
        if is_distinct:
            # For DISTINCT sum, we need to use a different approach
            # Sum distinct values by grouping and then summing
            result_col = F.sum(agg_column)  # Note: true DISTINCT sum requires subquery
        else:
            result_col = F.sum(agg_column)
    elif function_name == "avg":
        result_col = F.avg(agg_column)  # Note: DISTINCT avg requires special handling
    elif function_name == "mean":
        result_col = F.mean(agg_column)  # Note: DISTINCT mean requires special handling
    elif function_name == "min":
        result_col = F.min(agg_column)
    elif function_name == "max":
        result_col = F.max(agg_column)
    elif function_name == "first":
        result_col = F.first(agg_column)
    elif function_name == "last":
        result_col = F.last(agg_column)
    elif function_name == "collect_list":
        result_col = F.collect_list(agg_column)  # collect_list doesn't need DISTINCT (use collect_set for uniqueness)
    elif function_name == "collect_set":
        result_col = F.collect_set(agg_column)  # collect_set already provides uniqueness
    elif function_name == "array_agg":
        result_col = F.collect_list(agg_column)  # Alias for collect_list
    elif function_name == "stddev":
        result_col = F.stddev(agg_column)  # Note: DISTINCT stddev requires special handling
    elif function_name == "stddev_pop":
        result_col = F.stddev_pop(agg_column)
    elif function_name == "stddev_samp":
        result_col = F.stddev_samp(agg_column)
    elif function_name == "variance":
        result_col = F.variance(agg_column)
    elif function_name == "var_pop":
        result_col = F.var_pop(agg_column)
    elif function_name == "var_samp":
        result_col = F.var_samp(agg_column)
    elif function_name == "approx_count_distinct":
        result_col = F.approx_count_distinct(agg_column)  # Already distinct by nature
    elif function_name == "countdistinct":
        result_col = F.countDistinct(agg_column)  # Already distinct by nature
    elif function_name == "count_distinct":
        result_col = F.countDistinct(agg_column)  # Already distinct by nature
    elif hasattr(F, function_name):
        # Try to find the function in pyspark.sql.functions
        agg_func = getattr(F, function_name)
        result_col = agg_func(agg_column)
    else:
        raise ValueError(f"Unsupported aggregation function: {function_name}")
    
    # Apply alias if specified
    if "alias" in agg_expr and agg_expr["alias"]:
        result_col = result_col.alias(agg_expr["alias"])
    
    return result_col


def _extract_column_names_from_agg_expr(agg_expr: Dict[str, Any]) -> set:
    """
    Extract column names from an aggregation expression's column specification.
    
    Args:
        agg_expr: Aggregation expression dictionary with "column" key
    
    Returns:
        Set of column names referenced in the aggregation
    """
    column_names = set()
    column_spec = agg_expr.get("column")
    
    if column_spec is None:
        return column_names
    
    # If column is a string, use it directly
    if isinstance(column_spec, str):
        if column_spec != "*":  # Skip count(*) case
            # Handle qualified column names (e.g., "table.column" -> extract "column")
            if "." in column_spec:
                # For qualified names, take the last part as the column name
                column_names.add(column_spec.split(".")[-1])
            else:
                column_names.add(column_spec)
    
    # If column is a dict expression, extract column references
    elif isinstance(column_spec, dict):
        # Handle simple column reference: {"col": "column_name"}
        if "col" in column_spec:
            col_ref = column_spec["col"]
            if isinstance(col_ref, str):
                if "." in col_ref:
                    # For qualified names, take the last part
                    column_names.add(col_ref.split(".")[-1])
                else:
                    column_names.add(col_ref)
        
        # For complex expressions with function calls, recursively extract column references
        # This handles cases like {"fn": "concat", "args": [{"col": "col1"}, {"col": "col2"}]}
        elif "fn" in column_spec and "args" in column_spec:
            for arg in column_spec["args"]:
                if isinstance(arg, dict):
                    # Recursively extract from nested expressions
                    nested_cols = _extract_column_names_from_agg_expr({"column": arg})
                    column_names.update(nested_cols)
                elif isinstance(arg, str):
                    if "." in arg:
                        column_names.add(arg.split(".")[-1])
                    else:
                        column_names.add(arg)
        
        # Handle other expression types that might contain column references
        else:
            # Recursively search for "col" keys in nested structures
            def find_col_refs(obj):
                if isinstance(obj, dict):
                    if "col" in obj and isinstance(obj["col"], str):
                        col_ref = obj["col"]
                        if "." in col_ref:
                            column_names.add(col_ref.split(".")[-1])
                        else:
                            column_names.add(col_ref)
                    for value in obj.values():
                        find_col_refs(value)
                elif isinstance(obj, list):
                    for item in obj:
                        find_col_refs(item)
            
            find_col_refs(column_spec)
    
    return column_names


def apply_aggregations(df: DataFrame, agg_spec: AggregationSpec, 
                      aliased_dfs: Dict[str, DataFrame]) -> DataFrame:
    """
    Apply aggregation operations to DataFrame.
    
    Supports two modes:
    1. When group_by_all is False/None/omitted:
       - If group_by is specified: uses the provided group_by columns
       - If group_by is None/empty: performs global aggregation (no grouping)
    2. When group_by_all is True:
       - Automatically derives group_by from all non-aggregating columns
       - Overrides explicit group_by if provided
    
    Args:
        df: Input DataFrame
        agg_spec: Aggregation specification
        aliased_dfs: Dictionary of table aliases to DataFrames
    
    Returns:
        DataFrame with aggregations applied
    """
    if not agg_spec.aggregations:
        raise ValueError("Aggregation specification must contain at least one aggregation")
    
    # Resolve all aggregation expressions
    agg_columns = []
    for agg_expr in agg_spec.aggregations:
        agg_col = resolve_aggregation_expression(agg_expr, aliased_dfs)
        agg_columns.append(agg_col)
    
    # Determine group_by columns
    if agg_spec.group_by_all is True:
        # Mode 2: Derive group_by dynamically from all non-aggregating columns
        # Extract all column names referenced in aggregations
        excluded_columns = set()
        for agg_expr in agg_spec.aggregations:
            agg_col_names = _extract_column_names_from_agg_expr(agg_expr)
            excluded_columns.update(agg_col_names)
            # Also exclude the aggregation result alias
            if "alias" in agg_expr:
                excluded_columns.add(agg_expr["alias"])
        
        # Get all columns from DataFrame
        available_columns = set(df.columns)
        
        # Derive group_by: all columns except those being aggregated
        group_by_columns = available_columns - excluded_columns
        
        if group_by_columns:
            # Use safe column references for group by columns
            group_by_cols = [safe_col(col_name) for col_name in sorted(group_by_columns)]
            grouped_df = df.groupBy(*group_by_cols)
            result_df = grouped_df.agg(*agg_columns)
        else:
            # If all columns are being aggregated, perform global aggregation (no grouping)
            result_df = df.agg(*agg_columns)
    elif agg_spec.group_by:
        # Mode 1: Use explicitly specified group_by columns (existing behavior)
        # Validate that group by columns exist
        available_columns = df.columns
        missing_columns = set(agg_spec.group_by) - set(available_columns)
        if missing_columns:
            raise ValueError(f"Group by columns not found in DataFrame: {missing_columns}")
        
        # Use safe column references for group by columns
        group_by_cols = [safe_col(col_name) for col_name in agg_spec.group_by]
        grouped_df = df.groupBy(*group_by_cols)
        result_df = grouped_df.agg(*agg_columns)
    else:
        # group_by_all is False/None/omitted and group_by is None/empty
        # Perform global aggregation (no grouping)
        result_df = df.agg(*agg_columns)
    
    # Apply HAVING clause if specified
    if agg_spec.having:
        having_condition = evaluate_predicate(agg_spec.having, aliased_dfs)
        result_df = result_df.filter(having_condition)
    
    # Apply array sorting if specified
    if agg_spec.array_sorts:
        result_df = apply_array_sorts(result_df, agg_spec.array_sorts)
    
    return result_df


def apply_array_sorts(df: DataFrame, array_sorts: List[Dict[str, Any]]) -> DataFrame:
    """
    Apply sorting to array columns created by collect_list or collect_set.
    
    Args:
        df: Input DataFrame with array columns
        array_sorts: List of array sort specifications
        
    Array sort specification format:
    {
        "column": "array_column_name",
        "sort_by": [
            {"field": "field_name", "direction": "asc|desc"},
            {"field": "field_name", "direction": "asc|desc"}
        ],
        "nulls": "first|last"  # Optional, default is "last"
    }
    
    Returns:
        DataFrame with sorted arrays
    """
    from pyspark.sql.functions import array_sort, col, desc, asc, when, isnull, expr
    from pyspark.sql.types import ArrayType, StructType, MapType, StringType
    
    result_df = df
    
    for sort_spec in array_sorts:
        column_name = sort_spec['column'] 
        sort_fields = sort_spec["sort_by"]
        nulls_position = sort_spec.get("nulls", "last")
        
        # Validate column exists
        if column_name not in df.columns:
            raise ValueError(f"Array sort column '{column_name}' not found in DataFrame. Available columns: {df.columns}")
        
        # Get column reference with safe column name handling
        array_col = safe_col(column_name)
        
        # Get the array column's data type
        array_field = next((field for field in df.schema.fields if field.name == column_name), None)
        if not array_field:
            raise ValueError(f"Could not find schema information for column '{column_name}'")
            
        if not isinstance(array_field.dataType, ArrayType):
            raise ValueError(f"Column '{column_name}' is not an array type. Found: {array_field.dataType}")
        
        element_type = array_field.dataType.elementType
        
        # Handle different array element types
        if isinstance(element_type, StructType):
            # Struct arrays - can sort by struct fields
            result_df = _sort_struct_array(result_df, column_name, sort_fields, nulls_position)
            
        elif isinstance(element_type, MapType):
            # Map arrays - sort by map keys/values
            result_df = _sort_map_array(result_df, column_name, sort_fields, nulls_position)
            
        elif isinstance(element_type, StringType) and len(sort_fields) > 0 and "field" in sort_fields[0]:
            # String arrays with field-based sorting (JSON strings) - parse and sort
            result_df = _sort_json_string_array(result_df, column_name, sort_fields, nulls_position)
            
        elif len(sort_fields) == 1 and sort_fields[0].get("field") is None:
            # Simple arrays (primitives) - sort by value directly, no field needed
            # This handles Array<string>, Array<int>, Array<double>, etc.
            result_df = _sort_simple_array(result_df, column_name, sort_fields[0]["direction"], nulls_position)
            
        else:
            # Fallback: treat as simple array if no field specified
            if len(sort_fields) > 0:
                result_df = _sort_simple_array(result_df, column_name, sort_fields[0]["direction"], nulls_position)
            else:
                raise ValueError(f"Invalid sort specification for column '{column_name}': {sort_fields}")
    
    return result_df


def _sort_struct_array(df: DataFrame, column_name: str, sort_fields: List[Dict[str, str]], nulls_position: str) -> DataFrame:
    """
    Sort an array of structs by specified fields using a simple, reliable approach.
    
    This function transforms the array into individual rows, sorts using standard DataFrame operations,
    then collects back into arrays. This approach is much more reliable than complex SQL expressions.
    """
    from pyspark.sql.functions import explode, collect_list, row_number, desc, asc, col as spark_col
    from pyspark.sql import Window
    
    # Generate a unique identifier for grouping (to maintain original array grouping)
    temp_id_col = f"__temp_id_{column_name.replace('.', '_')}"
    temp_pos_col = f"__temp_pos_{column_name.replace('.', '_')}"
    temp_exploded_col = f"__temp_exploded_{column_name.replace('.', '_')}"
    
    col_ref = safe_column_name(column_name)
    
    # Step 1: Add row numbers to preserve original grouping
    window_spec = Window.orderBy(*[safe_col(c) for c in df.columns if c != column_name])
    df_with_id = df.withColumn(temp_id_col, row_number().over(window_spec))
    
    # Step 2: Explode the array with position to preserve order within arrays if needed
    df_exploded = df_with_id.select(
        "*",
        F.posexplode(col(col_ref)).alias(temp_pos_col, temp_exploded_col)
    ).drop(col_ref)
    
    # Step 3: Build sort expressions from the sort fields
    sort_expressions = []
    for field_spec in sort_fields:
        field_name = field_spec["field"]
        direction = field_spec.get("direction", "asc").lower()
        
        # Access struct field using dot notation
        field_col = col(f"{temp_exploded_col}.{field_name}")
        
        if direction == "desc":
            sort_expressions.append(desc(field_col))
        else:
            sort_expressions.append(asc(field_col))
    
    # Add grouping column as final sort to maintain deterministic order
    sort_expressions.append(asc(temp_id_col))
    sort_expressions.append(asc(temp_pos_col))  # Original position as tiebreaker
    
    # Step 4: Sort the exploded DataFrame
    df_sorted = df_exploded.orderBy(*sort_expressions)
    
    # Step 5: Collect back into arrays, grouped by original row
    group_by_cols = [safe_col(c) for c in df.columns if c != column_name] + [col(temp_id_col)]
    df_collected = df_sorted.groupBy(*group_by_cols).agg(
        collect_list(temp_exploded_col).alias(column_name)
    )
    
    # Step 6: Clean up temporary columns and restore original column order
    original_columns = df.columns
    result_df = df_collected.select(*[safe_col(c) for c in original_columns])
    
    return result_df


def _sort_json_string_array(df: DataFrame, column_name: str, sort_fields: List[Dict[str, str]], nulls_position: str) -> DataFrame:
    """Sort an array of JSON strings by parsing and sorting by specified fields."""
    from pyspark.sql.functions import array_sort, col, expr
    
    col_ref = safe_column_name(column_name)
    
    if len(sort_fields) == 1:
        field = sort_fields[0]
        field_name = field["field"]
        direction = field.get("direction", "asc").lower()
        
        if direction == "desc":
            sql_expr = f"""
            array_sort({col_ref}, (left, right) -> 
                CASE 
                    WHEN get_json_object(left, '$.{field_name}') < get_json_object(right, '$.{field_name}') THEN 1
                    WHEN get_json_object(left, '$.{field_name}') > get_json_object(right, '$.{field_name}') THEN -1
                    ELSE 0 
                END
            )"""
        else:
            sql_expr = f"""
            array_sort({col_ref}, (left, right) -> 
                CASE 
                    WHEN get_json_object(left, '$.{field_name}') < get_json_object(right, '$.{field_name}') THEN -1
                    WHEN get_json_object(left, '$.{field_name}') > get_json_object(right, '$.{field_name}') THEN 1
                    ELSE 0 
                END
            )"""
    else:
        # For multi-field sorting, use a simpler approach:
        # First sort by last field, then by second-to-last, etc.
        # This ensures multi-field sort order is maintained
        result_df = df
        
        # Apply sorting in reverse order (last field first)
        for field in reversed(sort_fields):
            field_name = field["field"]
            direction = field.get("direction", "asc").lower()
            
            if direction == "desc":
                sort_expr = f"""
                array_sort({col_ref}, (left, right) -> 
                    CASE 
                        WHEN get_json_object(left, '$.{field_name}') < get_json_object(right, '$.{field_name}') THEN 1
                        WHEN get_json_object(left, '$.{field_name}') > get_json_object(right, '$.{field_name}') THEN -1
                        ELSE 0 
                    END
                )"""
            else:
                sort_expr = f"""
                array_sort({col_ref}, (left, right) -> 
                    CASE 
                        WHEN get_json_object(left, '$.{field_name}') < get_json_object(right, '$.{field_name}') THEN -1
                        WHEN get_json_object(left, '$.{field_name}') > get_json_object(right, '$.{field_name}') THEN 1
                        ELSE 0 
                    END
                )"""
            
            result_df = result_df.withColumn(column_name, expr(sort_expr))
        
        return result_df
    
    sorted_col = expr(sql_expr)
    return df.withColumn(column_name, sorted_col)


def _sort_map_array(df: DataFrame, column_name: str, sort_fields: List[Dict[str, str]], nulls_position: str) -> DataFrame:
    """Sort an array of maps by specified keys."""
    from pyspark.sql.functions import array_sort, col, expr
    
    col_ref = safe_column_name(column_name)
    
    if len(sort_fields) == 1:
        field = sort_fields[0]
        field_name = field["field"]  # This would be the map key
        direction = field.get("direction", "asc").lower()
        
        # Sort by map key value
        direction_clause = "1, -1" if direction == "desc" else "-1, 1"
        
        sql_expr = f"""
        array_sort(
            {col_ref},
            (left, right) -> 
                CASE 
                    WHEN left['{field_name}'] < right['{field_name}'] THEN {direction_clause.split(',')[0]}
                    WHEN left['{field_name}'] > right['{field_name}'] THEN {direction_clause.split(',')[1]}
                    ELSE 0 
                END
        )
        """
        
        sorted_col = expr(sql_expr)
    else:
        # Multi-field map sorting
        conditions = []
        for i, field in enumerate(sort_fields):
            field_name = field["field"]
            direction = field.get("direction", "asc").lower()
            direction_clause = "1, -1" if direction == "desc" else "-1, 1"
            
            if i == len(sort_fields) - 1:
                conditions.append(f"""
                    CASE 
                        WHEN left['{field_name}'] < right['{field_name}'] THEN {direction_clause.split(',')[0]}
                        WHEN left['{field_name}'] > right['{field_name}'] THEN {direction_clause.split(',')[1]}
                        ELSE 0 
                    END
                """)
            else:
                conditions.append(f"""
                    CASE 
                        WHEN left['{field_name}'] < right['{field_name}'] THEN {direction_clause.split(',')[0]}
                        WHEN left['{field_name}'] > right['{field_name}'] THEN {direction_clause.split(',')[1]}
                        ELSE
                """)
        
        sql_expr = f"""
        array_sort(
            {col_ref},
            (left, right) -> 
                {' '.join(conditions) + ' 0' + ' END' * (len(sort_fields) - 1)}
        )
        """
        
        sorted_col = expr(sql_expr)
    
    return df.withColumn(column_name, sorted_col)


def _sort_simple_array(df: DataFrame, column_name: str, direction: str, nulls_position: str) -> DataFrame:
    """Sort a simple array (primitives) by value."""
    from pyspark.sql.functions import array_sort, sort_array, col, desc
    
    col_ref = safe_column_name(column_name)
    
    if direction.lower() == "desc":
        # Use sort_array with descending order
        sorted_col = sort_array(col(col_ref), asc=False)
    else:
        # Use sort_array with ascending order (default)
        sorted_col = sort_array(col(col_ref), asc=True)
    
    return df.withColumn(column_name, sorted_col)

def update_current_reference(aliased_dfs: Dict[str, DataFrame], df: DataFrame) -> None:
    """
    Update the "current" reference in aliased_dfs dictionary.
    
    Args:
        aliased_dfs: Dictionary of table aliases to DataFrames
        df: DataFrame to set as current
    """
    aliased_dfs["current"] = df

# ============================================================================
# VALIDATION FUNCTIONS
# ============================================================================

def validate_enum_column(df: DataFrame, column: str, allowed_values: List[Any], 
                        action: str = "flag", replacement_value: Any = None) -> Tuple[DataFrame, Dict[str, Any]]:
    """
    Validate enum values in a column with configurable actions.
    
    Args:
        df: Input DataFrame
        column: Column name to validate
        allowed_values: List of allowed enum values
        action: Action to take on validation failure ("flag", "filter", "replace", "fail")
        replacement_value: Value to use when action is "replace"
    
    Returns:
        Tuple of (processed_dataframe, validation_report)
    """
    from pyspark.sql.functions import when, col, sum as spark_sum
    
    # Input validation
    if not allowed_values:
        raise ValueError("allowed_values cannot be empty")
    
    if column not in df.columns:
        raise ValueError(f"Column '{column}' not found in DataFrame. Available columns: {df.columns}")
    
    if action == "replace" and replacement_value is None:
        raise ValueError("replacement_value is required when action is 'replace'")
    
    # Handle column names with dots using safe column helper
    col_ref = safe_column_name(column)
    
    # Create validation condition
    valid_condition = col(col_ref).isin(*allowed_values)
    
    # Count violations for reporting
    total_rows = df.count()
    valid_rows = df.filter(valid_condition).count() if total_rows > 0 else 0
    invalid_rows = total_rows - valid_rows
    
    # Get sample of invalid values (for reporting)
    invalid_samples = []
    if invalid_rows > 0:
        invalid_values_df = df.filter(~valid_condition).select(col_ref).distinct().limit(10)
        invalid_samples = [row[column] if "." not in column else getattr(row, column) 
                          for row in invalid_values_df.collect()]
    
    # Apply action
    result_df = df
    if action == "flag":
        # Add validation flag column
        flag_column_name = f"{column.replace('.', '_')}_valid"
        result_df = df.withColumn(flag_column_name, valid_condition)
    elif action == "filter":
        # Remove invalid rows
        result_df = df.filter(valid_condition)
    elif action == "replace":
        # Replace invalid values
        if replacement_value is not None:
            result_df = df.withColumn(column, 
                when(valid_condition, col(col_ref)).otherwise(replacement_value))
    elif action == "fail" and invalid_rows > 0:
        raise ValueError(f"Validation failed for column '{column}': {invalid_rows} invalid values found. "
                        f"Invalid samples: {invalid_samples[:5]}")
    
    # Validation report
    report = {
        "column": column,
        "rule_type": "enum",
        "total_rows": total_rows,
        "valid_rows": valid_rows,
        "invalid_rows": invalid_rows,
        "validity_percentage": (valid_rows / total_rows * 100) if total_rows > 0 else 100.0,
        "allowed_values": allowed_values,
        "invalid_samples": invalid_samples,
        "action_taken": action,
        "status": "passed" if invalid_rows == 0 else "failed"
    }
    
    return result_df, report

def validate_range_column(df: DataFrame, column: str, min_value: Any = None, max_value: Any = None,
                         action: str = "flag", replacement_value: Any = None) -> Tuple[DataFrame, Dict[str, Any]]:
    """
    Validate range values in a column.
    
    Args:
        df: Input DataFrame
        column: Column name to validate
        min_value: Minimum allowed value (inclusive)
        max_value: Maximum allowed value (inclusive)
        action: Action to take on validation failure
        replacement_value: Value to use when action is "replace"
    
    Returns:
        Tuple of (processed_dataframe, validation_report)
    """
    from pyspark.sql.functions import when, col
    
    # Input validation
    if min_value is None and max_value is None:
        raise ValueError("Range validation requires at least one of min_value or max_value")
    
    if min_value is not None and max_value is not None and min_value > max_value:
        raise ValueError(f"min_value ({min_value}) cannot be greater than max_value ({max_value})")
    
    if column not in df.columns:
        raise ValueError(f"Column '{column}' not found in DataFrame. Available columns: {df.columns}")
    
    if action == "replace" and replacement_value is None:
        raise ValueError("replacement_value is required when action is 'replace'")
    
    col_ref = safe_column_name(column)
    
    # Create validation condition
    conditions = []
    if min_value is not None:
        conditions.append(col(col_ref) >= min_value)
    if max_value is not None:
        conditions.append(col(col_ref) <= max_value)
    
    valid_condition = conditions[0]
    for condition in conditions[1:]:
        valid_condition = valid_condition & condition
    
    # Count violations for reporting
    total_rows = df.count()
    valid_rows = df.filter(valid_condition).count() if total_rows > 0 else 0
    invalid_rows = total_rows - valid_rows
    
    # Get sample of invalid values
    invalid_samples = []
    if invalid_rows > 0:
        invalid_values_df = df.filter(~valid_condition).select(col_ref).distinct().limit(10)
        invalid_samples = [row[column] if "." not in column else getattr(row, column) 
                          for row in invalid_values_df.collect()]
    
    # Apply action
    result_df = df
    if action == "flag":
        flag_column_name = f"{column.replace('.', '_')}_valid"
        result_df = df.withColumn(flag_column_name, valid_condition)
    elif action == "filter":
        result_df = df.filter(valid_condition)
    elif action == "replace":
        if replacement_value is not None:
            result_df = df.withColumn(column, 
                when(valid_condition, col(col_ref)).otherwise(replacement_value))
    elif action == "fail" and invalid_rows > 0:
        raise ValueError(f"Range validation failed for column '{column}': {invalid_rows} invalid values found")
    
    # Validation report
    report = {
        "column": column,
        "rule_type": "range",
        "total_rows": total_rows,
        "valid_rows": valid_rows,
        "invalid_rows": invalid_rows,
        "validity_percentage": (valid_rows / total_rows * 100) if total_rows > 0 else 100.0,
        "min_value": min_value,
        "max_value": max_value,
        "invalid_samples": invalid_samples,
        "action_taken": action,
        "status": "passed" if invalid_rows == 0 else "failed"
    }
    
    return result_df, report

def apply_validations(df: DataFrame, validation_spec: ValidationSpec) -> Tuple[DataFrame, Dict[str, Any]]:
    """
    Apply all validation rules to the DataFrame.
    
    Args:
        df: Input DataFrame
        validation_spec: Validation specification
    
    Returns:
        Tuple of (validated_dataframe, validation_summary)
    """
    result_df = df
    validation_reports = []
    
    for rule in validation_spec.rules:
        if rule.column not in df.columns:
            # Skip validation for missing columns
            validation_reports.append({
                "column": rule.column,
                "rule_type": rule.rule_type,
                "status": "skipped",
                "reason": "Column not found in DataFrame",
                "available_columns": df.columns
            })
            continue
        
        try:
            if rule.rule_type == "enum":
                if not rule.allowed_values:
                    raise ValueError(f"Enum validation requires 'allowed_values' for column '{rule.column}'")
                result_df, report = validate_enum_column(
                    result_df, rule.column, rule.allowed_values, 
                    rule.action, rule.replacement_value
                )
                validation_reports.append(report)
            elif rule.rule_type == "range":
                result_df, report = validate_range_column(
                    result_df, rule.column, rule.min_value, rule.max_value,
                    rule.action, rule.replacement_value
                )
                validation_reports.append(report)
            else:
                validation_reports.append({
                    "column": rule.column,
                    "rule_type": rule.rule_type,
                    "status": "skipped",
                    "reason": f"Unsupported validation rule type: {rule.rule_type}"
                })
        except Exception as e:
            if rule.action == "fail":
                raise
            validation_reports.append({
                "column": rule.column,
                "rule_type": rule.rule_type,
                "status": "error",
                "reason": str(e)
            })
    
    # Compile summary
    total_rules = len(validation_spec.rules)
    successful_validations = len([r for r in validation_reports if r.get("status") == "passed"])
    failed_validations = len([r for r in validation_reports if r.get("status") == "failed"])
    skipped_validations = len([r for r in validation_reports if r.get("status") == "skipped"])
    error_validations = len([r for r in validation_reports if r.get("status") == "error"])
    
    summary = {
        "total_rules": total_rules,
        "successful_validations": successful_validations,
        "failed_validations": failed_validations,
        "skipped_validations": skipped_validations,
        "error_validations": error_validations,
        "validation_reports": validation_reports if validation_spec.summary_mode == "detailed" else [],
        "overall_status": "passed" if failed_validations == 0 and error_validations == 0 else "failed"
    }
    
    # Handle fail_on_violations
    if validation_spec.fail_on_violations:
        failed_rules = [r for r in validation_reports if r.get("status") in ["failed", "error"]]
        if failed_rules:
            failed_columns = [r["column"] for r in failed_rules]
            raise ValueError(f"Validation failed: Rules failed for columns: {failed_columns}")
    
    return result_df, summary


# ============================================================================
# FUNCTIONAL COMPOSITION UTILITIES
# ============================================================================

def pipe(*functions: DataFrameTransform) -> DataFrameTransform:
    """
    Compose functions left-to-right (pipe style).
    
    Example:
        transform = pipe(
            lambda df: df.filter(col("status") == "active"),
            lambda df: df.select("id", "name"),
            lambda df: df.limit(100)
        )
        result = transform(source_df)
    """
    def composed_transform(df: DataFrame) -> DataFrame:
        return reduce(lambda acc_df, func: func(acc_df), functions, df)
    return composed_transform

def compose(*functions: DataFrameTransform) -> DataFrameTransform:
    """
    Compose functions right-to-left (mathematical style).
    
    Example:
        transform = compose(
            lambda df: df.limit(100),
            lambda df: df.select("id", "name"),
            lambda df: df.filter(col("status") == "active")
        )
        result = transform(source_df)  # Applies filter, then select, then limit
    """
    def composed_transform(df: DataFrame) -> DataFrame:
        return reduce(lambda acc_df, func: func(acc_df), reversed(functions), df)
    return composed_transform


def calculate_hwm_value(spec: DQFSpec, aliased_dfs: Dict[str, DataFrame]) -> Optional[Dict[str, Any]]:
    """
    Calculate new HWM value for the single table that has HWM column specified.
    Uses the source table DataFrame to get accurate HWM value before joins/transformations.
    
    Args:
        spec: DQF specification containing table specs
        aliased_dfs: Dictionary of table alias to DataFrame (source tables)
    
    Returns:
        Dictionary with HWM information for the single HWM table, or None if no HWM table
    """
    # Find the table with HWM configuration
    hwm_table = None
    for table_spec in spec.tables:
        if table_spec.hwm_column_name:
            hwm_table = table_spec
            break
    
    if not hwm_table:
        return None

    try:
        # Get the source table DataFrame (before joins/transformations)
        source_df = aliased_dfs.get(hwm_table.alias)
        if source_df is None:
            return {
                "table_alias": hwm_table.alias,
                "hwm_column_name": hwm_table.hwm_column_name,
                "previous_hwm_value": hwm_table.hwm_current_value,
                "new_hwm_value": hwm_table.hwm_current_value,
                "error": f"Source table DataFrame not found for alias '{hwm_table.alias}'"
            }
        
        # Check if HWM column exists in the source DataFrame
        if hwm_table.hwm_column_name_prefixed() not in source_df.columns:
            return {
                "table_alias": hwm_table.alias,
                "hwm_column_name": hwm_table.hwm_column_name,
                "previous_hwm_value": hwm_table.hwm_current_value,
                "new_hwm_value": hwm_table.hwm_current_value,
                "error": f"HWM column '{hwm_table.hwm_column_name}' not found in source table. Available columns: {source_df.columns}"
            }
        
        # Check if source DataFrame is empty (no rows to process)
        row_count = source_df.count()
        if row_count == 0:
            return {
                "table_alias": hwm_table.alias,
                "hwm_column_name": hwm_table.hwm_column_name,
                "previous_hwm_value": hwm_table.hwm_current_value,
                "new_hwm_value": hwm_table.hwm_current_value,  # Propagate input HWM
                "records_processed": 0,
                "note": "No records found in source table after filtering - HWM value unchanged"
            }
        
        # Calculate max value for the HWM column from source table
        max_hwm_row = source_df.agg({hwm_table.hwm_column_name_safe(): "max"}).collect()[0]
        max_hwm_value = max_hwm_row[f"max({hwm_table.hwm_column_name_prefixed()})"]
        
        if max_hwm_value is not None:
            return {
                "table_alias": hwm_table.alias,
                "hwm_column_name": hwm_table.hwm_column_name,
                "previous_hwm_value": hwm_table.hwm_current_value,
                "new_hwm_value": str(max_hwm_value),  # Convert to string for JSON serialization
                "records_processed": row_count
            }
        else:
            # All HWM values are NULL - propagate input HWM
            return {
                "table_alias": hwm_table.alias,
                "hwm_column_name": hwm_table.hwm_column_name,
                "previous_hwm_value": hwm_table.hwm_current_value,
                "new_hwm_value": hwm_table.hwm_current_value,  # Propagate input HWM
                "records_processed": row_count,
                "note": "All HWM column values are NULL - HWM value unchanged"
            }
            
    except Exception as e:
        # Handle any errors in HWM calculation
        return {
            "table_alias": hwm_table.alias,
            "hwm_column_name": hwm_table.hwm_column_name,
            "previous_hwm_value": hwm_table.hwm_current_value,
            "new_hwm_value": hwm_table.hwm_current_value,  # Keep same value on error
            "error": f"Failed to calculate HWM: {str(e)}"
        }

def calculate_table_hwm_value(df: DataFrame, hwm_column_name: str, previous_hwm_value: Optional[str] = None) -> Dict[str, Any]:
    """
    Calculate new HWM value from a single DataFrame.
    
    Args:
        df: DataFrame to calculate HWM from
        hwm_column_name: Name of the HWM column
        previous_hwm_value: Previous HWM value for reference
    
    Returns:
        Dictionary with HWM information
    """
    try:
        if hwm_column_name not in df.columns:
            return {
                "hwm_column_name": hwm_column_name,
                "previous_hwm_value": previous_hwm_value,
                "new_hwm_value": previous_hwm_value,
                "error": f"HWM column '{hwm_column_name}' not found in DataFrame columns: {df.columns}"
            }
        
        # Calculate max value for the HWM column
        max_hwm_row = df.agg({hwm_column_name: "max"}).collect()[0]
        max_hwm_value = max_hwm_row[f"max({hwm_column_name})"]
        
        return {
            "hwm_column_name": hwm_column_name,
            "previous_hwm_value": previous_hwm_value,
            "new_hwm_value": str(max_hwm_value) if max_hwm_value is not None else previous_hwm_value,
            "records_processed": df.count()
        }
        
    except Exception as e:
        return {
            "hwm_column_name": hwm_column_name,
            "previous_hwm_value": previous_hwm_value,
            "new_hwm_value": previous_hwm_value,
            "error": f"Failed to calculate HWM: {str(e)}"
        }


# ============================================================================
# DATA MASKING FUNCTIONS
# ============================================================================

def mask_default(value_col: 'Column', options: Optional[Dict[str, Any]] = None) -> 'Column':
    """
    Default masking function - replaces all non-null values with 'xxxxxxxxxx'.
    
    Args:
        value_col: Column to mask
        options: Optional masking options (not used for default)
    
    Returns:
        Masked column
    """
    return F.when(value_col.isNotNull(), lit("xxxxxxxxxx")).otherwise(lit(None))


def mask_partial(value_col: 'Column', options: Optional[Dict[str, Any]] = None) -> 'Column':
    """
    Partial masking function - shows first/last N characters, masks the middle.
    Uses regexp_replace to work within PySpark's API constraints.
    
    Args:
        value_col: Column to mask
        options: {
            "show_first": int (default 0),
            "show_last": int (default 4),
            "mask_char": str (default "X")
        }
    
    Returns:
        Partially masked column
    """
    options = options or {}
    show_first = options.get("show_first", 0)
    show_last = options.get("show_last", 4)
    mask_char = options.get("mask_char", "X")
    
    value_str = value_col.cast("string")
    
    # Use regexp_replace to mask characters - it replaces each matched char with mask_char
    # Key: use '.' to match any character, and it will preserve the count
    if show_first > 0 and show_last > 0:
        # Show both first and last: "1234567890" -> "123XXXX890" (show_first=3, show_last=3)
        # Pattern: match middle section and replace each character
        pattern = f'^(.{{{show_first}}})(.+)(.{{{show_last}}})$'
        # We need to replace each character in group 2 with mask_char
        # Trick: use nested regexp_replace - first isolate middle, replace chars, then concat
        middle_section = F.regexp_extract(value_str, pattern, 2)
        masked_middle = F.regexp_replace(middle_section, '.', mask_char)
        first_section = F.substring(value_str, 1, show_first)
        last_section = F.substring(value_str, -(show_last), show_last)
        result = F.concat(first_section, masked_middle, last_section)
    elif show_first > 0:
        # Show only first: "1234567890" -> "123XXXXXXX"
        # Get first part, then mask the rest
        first_section = F.substring(value_str, 1, show_first)
        rest_section = F.substring(value_str, show_first + 1, 1000)
        masked_rest = F.regexp_replace(rest_section, '.', mask_char)
        result = F.concat(first_section, masked_rest)
    elif show_last > 0:
        # Show only last: "1234567890" -> "XXXXXXX890"
        # Need to mask from start, but can't use dynamic substring
        # Use regexp_extract to get the part before last N chars, then mask it
        pattern = f'^(.+)(.{{{show_last}}})$'
        before_last = F.regexp_extract(value_str, pattern, 1)
        last_section = F.regexp_extract(value_str, pattern, 2)
        masked_before = F.regexp_replace(before_last, '.', mask_char)
        result = F.concat(masked_before, last_section)
    else:
        # Mask everything - replace every character
        result = F.regexp_replace(value_str, '.', mask_char)
    
    return F.when(value_col.isNotNull(), result).otherwise(lit(None))


def mask_email(value_col: 'Column', options: Optional[Dict[str, Any]] = None) -> 'Column':
    """
    Email masking function - masks local part, optionally shows domain.
    
    Args:
        value_col: Column containing email addresses
        options: {
            "show_domain": bool (default True),
            "show_first": int (default 1)
        }
    
    Returns:
        Masked email column
    """
    options = options or {}
    show_domain = options.get("show_domain", True)
    show_first = options.get("show_first", 1)
    
    value_str = value_col.cast("string")
    
    # Find position of @ character
    at_pos = F.instr(value_str, '@')
    
    # Use regexp_replace for dynamic masking within PySpark's API constraints
    if not show_domain:
        # Mask entire local part and domain: john@example.com -> ***@***.***
        result = lit("***@***.***")
    elif show_first > 0:
        # Show first N characters of local part: john@example.com -> j***@example.com
        # Use regexp_replace to mask everything after first N chars before @
        if show_first == 1:
            # Replace everything except first char before @ with ***
            result = F.regexp_replace(value_str, r'^(.)([^@]+)(@.*)$', r'$1***$3')
        elif show_first == 2:
            result = F.regexp_replace(value_str, r'^(..)([^@]+)(@.*)$', r'$1***$3')
        elif show_first == 3:
            result = F.regexp_replace(value_str, r'^(...)([^@]+)(@.*)$', r'$1***$3')
        else:
            # For other values, use a more general pattern
            result = F.regexp_replace(value_str, r'^(.{' + str(show_first) + r'})([^@]+)(@.*)$', r'$1***$3')
    else:
        # Mask entire local part but show domain: john@example.com -> ***@example.com
        result = F.regexp_replace(value_str, r'^[^@]+(@.*)$', r'***$1')
    
    return F.when(value_col.isNotNull() & (at_pos > 0), result).otherwise(mask_default(value_col))


def mask_phone(value_col: 'Column', options: Optional[Dict[str, Any]] = None) -> 'Column':
    """
    Phone number masking function.
    
    Args:
        value_col: Column containing phone numbers
        options: {
            "show_last": int (default 4),
            "mask_char": str (default "X")
        }
    
    Returns:
        Masked phone column
    """
    return mask_partial(value_col, options or {"show_last": 4, "mask_char": "X"})


def mask_credit_card(value_col: 'Column', options: Optional[Dict[str, Any]] = None) -> 'Column':
    """
    Credit card masking function - shows last 4 digits.
    
    Args:
        value_col: Column containing credit card numbers
        options: Not used
    
    Returns:
        Masked credit card column
    """
    return mask_partial(value_col, {"show_last": 4, "mask_char": "*"})


def mask_hash(value_col: 'Column', options: Optional[Dict[str, Any]] = None) -> 'Column':
    """
    Hash masking function - replaces value with SHA-256 hash.
    
    Args:
        value_col: Column to hash
        options: Not used
    
    Returns:
        Hashed column
    """
    return F.when(value_col.isNotNull(), F.sha2(value_col.cast("string"), 256)).otherwise(lit(None))


def mask_custom(value_col: 'Column', options: Optional[Dict[str, Any]] = None) -> 'Column':
    """
    Apply custom masking transformation using an expression.
    
    The expression should be provided in the options dict under the 'expr' key.
    Within the expression, use {"col": "value"} to reference the column being masked.
    
    Args:
        value_col: Column to mask
        options: Masking options containing:
            - expr: DQF expression to apply (required)
            - Any column reference to "value" will be replaced with the actual column
    
    Returns:
        Masked column based on custom expression
    
    Examples:
        # Expression with column reference
        options = {
            "expr": {
                "fn": "concat",
                "args": [
                    {"fn": "left", "args": [{"col": "value"}, {"lit": 3}]},
                    {"lit": "***"}
                ]
            }
        }
        
        # Constant literal (applies to all rows including nulls)
        options = {
            "expr": {"lit": "REDACTED"}
        }
    """
    if not options or "expr" not in options:
        raise ValueError("mask_custom requires an 'expr' in options")
    
    expr = options["expr"]
    
    # Helper function to recursively substitute column references
    def substitute_value_column(expr_dict: Dict[str, Any], col_obj: 'Column') -> Tuple['Column', bool]:
        """
        Recursively resolve expression, substituting 'value' with col_obj.
        Returns (resolved_column, uses_value_column) where uses_value_column indicates
        if the expression references the 'value' column.
        """
        if "col" in expr_dict:
            col_name = expr_dict["col"]
            if col_name == "value":
                return col_obj, True
            else:
                # Some other column reference - this shouldn't happen in mask_custom
                return col(col_name), False
        
        if "lit" in expr_dict:
            return create_literal_expression(expr_dict["lit"]), False
        
        if "fn" in expr_dict:
            fn_name = expr_dict["fn"]
            raw_args = expr_dict.get("args", [])
            # Positions where literal raw values are required (not Columns)
            _literal_positions = {
                "cast": {1}, "concat_ws": {0}, "date_format": {1},
                "format_string": {0}, "format_number": {1},
                "regexp_replace": {1, 2}, "regexp_extract": {1, 2},
                "substring": {1, 2}, "substr": {1, 2},
                "date_add": {1}, "date_sub": {1}, "add_months": {1},
                "split": {1}, "round": {1}, "bround": {1},
            }.get(fn_name, set())
            # Recursively substitute in arguments
            args = []
            uses_value = False
            for i, arg in enumerate(raw_args):
                if i in _literal_positions and isinstance(arg, dict) and "lit" in arg:
                    args.append(arg["lit"])
                else:
                    arg_col, arg_uses_value = substitute_value_column(arg, col_obj)
                    args.append(arg_col)
                    uses_value = uses_value or arg_uses_value
            
            # Handle special functions
            if fn_name == "cast" and len(args) == 2:
                return args[0].cast(args[1]), uses_value
            
            # Get function from pyspark.sql.functions
            if hasattr(F, fn_name):
                fn = getattr(F, fn_name)
                return fn(*args), uses_value
            else:
                raise ValueError(f"Unsupported function: {fn_name}")
        
        if "cast" in expr_dict:
            cast_spec = expr_dict["cast"]
            inner_expr, uses_value = substitute_value_column(cast_spec["expr"], col_obj)
            return inner_expr.cast(cast_spec["dataType"]), uses_value
        
        raise ValueError(f"Unsupported expression in mask_custom: {expr_dict}")
    
    # Apply the substitution
    result, uses_value_column = substitute_value_column(expr, value_col)
    
    # If the expression doesn't reference the value column (e.g., just a literal),
    # return it directly without null handling
    if not uses_value_column:
        return result
    
    # Otherwise, apply null handling to preserve null values
    return F.when(value_col.isNotNull(), result).otherwise(lit(None))


# Masking functions registry
MASKING_FUNCTIONS: Dict[str, Callable[['Column', Optional[Dict[str, Any]]], 'Column']] = {
    "default": mask_default,
    "partial": mask_partial,
    "email": mask_email,
    "phone": mask_phone,
    "credit_card": mask_credit_card,
    "hash": mask_hash,
    "custom": mask_custom
}


def encrypt_value(value_col: 'Column', encryption_key: str, encryption_method: str = "AES") -> 'Column':
    """
    Encrypt column values using specified encryption method.
    
    Args:
        value_col: Column to encrypt
        encryption_key: Encryption key (will be normalized to 16, 24, or 32 bytes)
        encryption_method: Encryption method (currently only "AES" supported)
    
    Returns:
        Encrypted column (base64-encoded string)
    """
    if encryption_method.upper() != "AES":
        raise ValueError(f"Unsupported encryption method: {encryption_method}. Only 'AES' is currently supported.")
    
    # Normalize encryption key to valid AES length (16, 24, or 32 bytes)
    # Use SHA-256 hash to get exactly 32 bytes from any input
    import hashlib
    normalized_key = hashlib.sha256(encryption_key.encode('utf-8')).digest()
    
    # Use PySpark's aes_encrypt function with the normalized key
    encrypted = F.base64(F.aes_encrypt(value_col.cast("string"), lit(normalized_key)))
    
    return F.when(value_col.isNotNull(), encrypted).otherwise(lit(None))


def apply_masking(df: DataFrame, masking_spec: MaskingSpec, aliased_dfs: Dict[str, DataFrame]) -> Tuple[DataFrame, Dict[str, Any]]:
    """
    Apply data masking to DataFrame columns.
    
    Process:
    1. For each masking rule:
       - If encrypt=True: encrypt original value and store in encrypted_data struct
       - Apply masking function to the column
    2. Create encrypted_data struct column containing all encrypted values
    
    Args:
        df: Input DataFrame
        masking_spec: Masking specification
        aliased_dfs: Dictionary of table aliases to DataFrames
    
    Returns:
        Tuple of (masked_dataframe, masking_summary)
    """
    result_df = df
    masking_reports = []
    encrypted_fields = {}
    
    # Validate encryption key if encryption is required
    needs_encryption = any(rule.encrypt for rule in masking_spec.rules)
    if needs_encryption and not masking_spec.encryption_key:
        raise ValueError("Encryption key is required when encrypt=True for any masking rule")
    
    try:
        # Process each masking rule
        for rule in masking_spec.rules:
            # Check if column exists
            if rule.column not in result_df.columns:
                masking_reports.append({
                    "column": rule.column,
                    "masking_function": rule.masking_function,
                    "status": "skipped",
                    "reason": f"Column '{rule.column}' not found in DataFrame"
                })
                continue
            
            # Get masking function
            masking_func = MASKING_FUNCTIONS.get(rule.masking_function)
            if not masking_func:
                masking_reports.append({
                    "column": rule.column,
                    "masking_function": rule.masking_function,
                    "status": "error",
                    "reason": f"Unknown masking function: {rule.masking_function}"
                })
                continue
            
            try:
                # Store encrypted value if requested
                if rule.encrypt and masking_spec.store_encrypted:
                    encrypted_col = encrypt_value(
                        safe_col(rule.column),
                        masking_spec.encryption_key,
                        masking_spec.encryption_method
                    )
                    # Store in dictionary for later struct creation
                    # Use safe column name without backticks for struct field name
                    field_name = rule.column.replace(".", "_")
                    encrypted_fields[field_name] = encrypted_col
                
                # Apply masking function
                masked_col = masking_func(safe_col(rule.column), rule.options)
                result_df = result_df.withColumn(rule.column, masked_col)
                
                masking_reports.append({
                    "column": rule.column,
                    "masking_function": rule.masking_function,
                    "encrypted": rule.encrypt,
                    "status": "completed"
                })
                
            except Exception as e:
                masking_reports.append({
                    "column": rule.column,
                    "masking_function": rule.masking_function,
                    "status": "error",
                    "reason": f"Masking failed: {str(e)}"
                })
        
        # Add encrypted_data struct column if there are encrypted fields
        if encrypted_fields and masking_spec.store_encrypted:
            result_df = result_df.withColumn(
                masking_spec.encrypted_column_name,
                F.struct(*[encrypted_col.alias(field_name) for field_name, encrypted_col in encrypted_fields.items()])
            )
        
        # Compile summary
        total_rules = len(masking_spec.rules)
        completed_maskings = len([r for r in masking_reports if r.get("status") == "completed"])
        skipped_maskings = len([r for r in masking_reports if r.get("status") == "skipped"])
        error_maskings = len([r for r in masking_reports if r.get("status") == "error"])
        encrypted_fields_count = len(encrypted_fields)
        
        summary = {
            "total_rules": total_rules,
            "completed_maskings": completed_maskings,
            "skipped_maskings": skipped_maskings,
            "error_maskings": error_maskings,
            "encrypted_fields_count": encrypted_fields_count,
            "encrypted_column_name": masking_spec.encrypted_column_name if encrypted_fields else None,
            "masking_reports": masking_reports,
            "overall_status": "completed" if error_maskings == 0 else "partial"
        }
        
        return result_df, summary
        
    except Exception as e:
        # Return original DataFrame with error summary
        error_summary = {
            "total_rules": len(masking_spec.rules),
            "completed_maskings": 0,
            "skipped_maskings": 0,
            "error_maskings": len(masking_spec.rules),
            "encrypted_fields_count": 0,
            "encrypted_column_name": None,
            "masking_reports": [],
            "overall_status": "failed",
            "error": str(e)
        }
        return df, error_summary


# ============================================================================
# LOOKUP TRANSFORMATION FUNCTIONS
# ============================================================================

def load_lookup_table(lookup_table_alias: str, aliased_dfs: Dict[str, DataFrame], effective_datetime: Optional[str] = None) -> DataFrame:
    """
    Load MCDS lookup table for transformations from aliased DataFrames.
    
    Args:
        lookup_table_alias: Alias for lookup table from DQF tables collection
        aliased_dfs: Dictionary of alias -> DataFrame mappings from DQF tables collection
        effective_datetime: Optional effective datetime in ISO format (e.g., "2023-01-15T10:30:00")
    
    Returns:
        DataFrame containing lookup data
        
    Expected MCDS lookup table schema:
        - rule_id: STRING - Unique identifier for the rule
        - source_system: STRING - Source system identifier
        - source_table: STRING - Source table name
        - source_column: STRING - Source column name
        - from_type: STRING - Source data type
        - to_entity_name: STRING - Target MCDS entity name
        - to_enum_name: STRING - Target MCDS enum name
        - to_default: STRING - Default value for unmatched cases
        - match_kind: STRING - Matching strategy
        - src_value_*: Various types for literal matching
        - src_range_*: Range matching fields
        - regex_pattern: STRING - Regex pattern for regex matching
        - tgt_value_string: STRING - Target transformed value
        - precedence: INT - Rule precedence (lower = higher priority)
        - locale: STRING - Optional locale
        - no_match_behavior: STRING - Behavior when no match found
        - is_active: BOOLEAN - Whether rule is active
        - effective_from: TIMESTAMP - Rule effective start time
        - effective_to: TIMESTAMP - Rule effective end time
        - updated_by: STRING - Who last updated
        - updated_at: TIMESTAMP - When last updated
    """
    try:
        # Load from aliased DataFrames
        if lookup_table_alias not in aliased_dfs:
            raise ValueError(f"Lookup table alias '{lookup_table_alias}' not found in tables collection")
        
        lookup_df = aliased_dfs[lookup_table_alias]
        
        # Validate required columns exist (all columns will be prefixed with alias)
        required_columns = [
            "rule_id", "source_system", "source_table", "source_column", 
            "from_type", "to_entity_name", "to_enum_name", "match_kind",
            "tgt_value_string", "precedence", "is_active"
        ]
        
        # Find columns that match the pattern alias.column_name
        prefixed_required_columns = []
        available_columns = set(lookup_df.columns)
        
        for req_col in required_columns:
            # Look for columns ending with .req_col
            matching_cols = [c for c in available_columns if c.endswith(f".{req_col}")]
            if matching_cols:
                prefixed_required_columns.append(matching_cols[0])  # Take first match
            else:
                prefixed_required_columns.append(req_col)  # Keep original if no match
        
        missing_columns = set(prefixed_required_columns) - available_columns
        
        if missing_columns:
            raise ValueError(f"Lookup table '{lookup_table_alias}' missing required columns: {missing_columns}")
        
        # Filter to active records - use helper function to get proper column name
        is_active_col = get_lookup_column_name(lookup_df, "is_active")

        lookup_df = lookup_df.filter(col(is_active_col) == True)
        
        # Debug: Show active status of remaining records
        # active_status = [getattr(row, is_active_col.split('.')[-1]) for row in lookup_df.select(is_active_col).distinct().collect()]
        
        # Apply temporal filtering if effective_datetime is provided
        if effective_datetime:
            effective_ts = lit(effective_datetime).cast("timestamp")
            
            # Get appropriate column names for temporal fields using helper function
            effective_from_col = get_lookup_column_name(lookup_df, "effective_from")
            effective_to_col = get_lookup_column_name(lookup_df, "effective_to")
            
            lookup_df = lookup_df.filter(
                (col(effective_from_col) <= effective_ts) &
                ((col(effective_to_col).isNull()) | (col(effective_to_col) >= effective_ts))
            )
        
        # Sort by precedence (lower number = higher priority)
        precedence_col = get_lookup_column_name(lookup_df, "precedence")
        
        lookup_df = lookup_df.orderBy(precedence_col)
        
        return lookup_df
        
    except Exception as e:
        raise RuntimeError(f"Failed to load lookup table '{lookup_table_alias}': {str(e)}") from e


def convert_source_value_to_type(source_value_col: 'Column', from_type: str) -> 'Column':
    """
    Convert source value column to the specified data type for matching.
    
    Args:
        source_value_col: Spark Column with the source value
        from_type: Target data type ("string", "int", "double", "boolean", "date", "timestamp")
    
    Returns:
        Converted Spark Column
    """
    if from_type.lower() == "string":
        return source_value_col.cast("string")
    elif from_type.lower() == "int":
        return source_value_col.cast("integer")
    elif from_type.lower() == "double":
        return source_value_col.cast("double")
    elif from_type.lower() == "boolean":
        return source_value_col.cast("boolean")
    elif from_type.lower() == "date":
        return source_value_col.cast("date")
    elif from_type.lower() == "timestamp":
        return source_value_col.cast("timestamp")
    else:
        # Default to string if unknown type
        return source_value_col.cast("string")


def create_match_condition(source_col: 'Column', lookup_rule_row: Any, from_type: str, locale: Optional[str] = None, lookup_df: DataFrame = None) -> 'Column':
    """
    Create match condition based on match_kind and rule configuration.
    
    Args:
        source_col: Source column to match against
        lookup_rule_row: Row object with the lookup rule data
        from_type: Source data type
        locale: Optional locale for case-insensitive matching
        lookup_df: Lookup DataFrame (with aliased column names)
    
    Returns:
        Spark Column with boolean match condition
    """
    # Convert source value to appropriate type
    typed_source_col = convert_source_value_to_type(source_col, from_type)
    
    # Helper function to get values from row using aliased column names
    def get_value(column_name: str):
        actual_column_name = get_lookup_column_name(lookup_df, column_name)
        # Remove backticks for Row access since Row uses the raw column name
        clean_column_name = actual_column_name.strip('`')
        return lookup_rule_row[clean_column_name] if clean_column_name in lookup_rule_row else None
    
    match_kind = get_value("match_kind")
    
    if match_kind == "EXACT":
        # Exact matching using appropriate typed column
        if from_type.lower() == "string":
            return typed_source_col == get_value("src_value_string")
        elif from_type.lower() in ["int", "double"]:
            return typed_source_col == get_value("src_value_number")
        elif from_type.lower() == "boolean":
            return typed_source_col == get_value("src_value_boolean")
        elif from_type.lower() == "date":
            return typed_source_col == get_value("src_value_date")
        elif from_type.lower() == "timestamp":
            return typed_source_col == get_value("src_value_timestamp")
    
    elif match_kind == "CI_EXACT":
        # Case-insensitive exact matching (convert both to lowercase)
        source_lower = F.lower(typed_source_col.cast("string"))
        target_value = get_value("src_value_string")
        target_lower = F.lower(lit(target_value)) if target_value else lit(None)
        return source_lower == target_lower
    
    elif match_kind == "REGEX":
        # Regex matching (convert source to string first)
        pattern = get_value("regex_pattern")
        if pattern:
            return typed_source_col.cast("string").rlike(pattern)
        else:
            return lit(False)  # No pattern means no match
    
    elif match_kind == "RANGE":
        # Range matching for numeric or date values
        if from_type.lower() in ["int", "double"]:
            start_val = get_value("src_range_start_number")
            end_val = get_value("src_range_end_number")
            conditions = []
            if start_val is not None:
                conditions.append(typed_source_col >= start_val)
            if end_val is not None:
                conditions.append(typed_source_col <= end_val)
            if conditions:
                return reduce(lambda a, b: a & b, conditions)
            else:
                return lit(False)
        elif from_type.lower() == "date":
            start_val = get_value("src_range_start_date")
            end_val = get_value("src_range_end_date")
            conditions = []
            if start_val is not None:
                conditions.append(typed_source_col >= start_val)
            if end_val is not None:
                conditions.append(typed_source_col <= end_val)
            if conditions:
                return reduce(lambda a, b: a & b, conditions)
            else:
                return lit(False)
        else:
            # Range matching not applicable for this type
            return lit(False)
    
    elif match_kind == "DEFAULT":
        # Default rule matches everything (used as fallback)
        return lit(True)
    
    else:
        # Unknown match kind
        return lit(False)


def get_lookup_column_name(lookup_df: DataFrame, base_column_name: str) -> str:
    """
    Get the actual column name for a lookup table column with alias prefix.
    
    Args:
        lookup_df: The lookup DataFrame (with aliased/prefixed columns)
        base_column_name: The base column name (e.g., "rule_id", "source_system")
    
    Returns:
        The actual column name to use with backticks (e.g., "`lookup_tbl.rule_id`")
    """
    # Find the column with the matching suffix
    matching_columns = [c for c in lookup_df.columns if c.endswith(f".{base_column_name}")]
    if matching_columns:
        # Return the column name wrapped in backticks for proper escaping
        return f"`{matching_columns[0]}`"
    else:
        raise ValueError(f"Column '{base_column_name}' not found in lookup DataFrame. Available columns: {lookup_df.columns}")


def get_lookup_row_value(lookup_row: Any, lookup_df: DataFrame, base_column_name: str) -> Any:
    """
    Get a value from a lookup table Row with aliased columns.
    
    Args:
        lookup_row: The Row object from lookup table collect()
        lookup_df: The lookup DataFrame (with aliased columns)
        base_column_name: The base column name (e.g., "tgt_value_string", "match_kind")
    
    Returns:
        The value from the Row for the specified column
    """
    actual_column_name = get_lookup_column_name(lookup_df, base_column_name)
    # Remove backticks for Row access since Row uses the raw column name
    clean_column_name = actual_column_name.strip('`')
    return lookup_row[clean_column_name]


def apply_lookup_transformation(df: DataFrame, rule: LookupRule, lookup_df: DataFrame) -> Tuple[DataFrame, Dict[str, Any]]:
    """
    Apply a single MCDS lookup transformation rule to a DataFrame.
    
    Args:
        df: Input DataFrame
        rule: MCDS lookup transformation rule
        lookup_df: MCDS lookup table DataFrame
    
    Returns:
        Tuple of (transformed_dataframe, transformation_report)
    """
    try:      

        # Check if column exists in DataFrame
        if rule.column not in df.columns:
            return df, {
                "column": rule.column,
                "source_system": rule.source_system,
                "source_table": rule.source_table,
                "source_column": rule.source_column,
                "to_entity_name": rule.to_entity_name,
                "to_enum_name": rule.to_enum_name,
                "status": "skipped",
                "reason": f"Column '{rule.column}' not found in DataFrame"
            }
        
       
        # Filter lookup data for this specific transformation rule
        # Get column names (handling aliased vs non-aliased DataFrames)
        source_system_col = get_lookup_column_name(lookup_df, "source_system")
        source_table_col = get_lookup_column_name(lookup_df, "source_table")
        source_column_col = get_lookup_column_name(lookup_df, "source_column")
        to_entity_name_col = get_lookup_column_name(lookup_df, "to_entity_name")
        to_enum_name_col = get_lookup_column_name(lookup_df, "to_enum_name")
        locale_col = get_lookup_column_name(lookup_df, "locale")
        
        filtered_lookup = lookup_df.filter(
            (col(source_system_col) == rule.source_system) &
            (col(source_table_col) == rule.source_table) &
            (col(source_column_col) == rule.source_column) &
            (col(to_entity_name_col) == rule.to_entity_name) &
            (col(to_enum_name_col) == rule.to_enum_name)
        )
       
        # Apply locale filter if specified
        if rule.locale:
            filtered_lookup = filtered_lookup.filter(
                (col(locale_col) == rule.locale) | col(locale_col).isNull()
            )
        
        lookup_count = filtered_lookup.count()
        
        if lookup_count == 0:
            return df, {
                "column": rule.column,
                "source_system": rule.source_system,
                "source_table": rule.source_table,
                "source_column": rule.source_column,
                "to_entity_name": rule.to_entity_name,
                "to_enum_name": rule.to_enum_name,
                "status": "skipped",
                "reason": f"No lookup rules found for specified transformation"
            }
        
        # Handle column names with dots using safe column helper
        source_col = safe_col(rule.column)
        
        # Collect all matching rules (already sorted by precedence)
        lookup_rules = filtered_lookup.collect()
        
        # Build cascading CASE WHEN expression for matching
        # Start with the highest precedence rule (lowest precedence number)
        case_expr = None
        default_value = None
        no_match_behavior = None
        
        active_rules_count = 0
        inactive_rules_count = 0
        
        for i, lookup_rule_row in enumerate(lookup_rules):

            # Use proper Row access - Row objects don't have .get() method!
            is_active = get_lookup_row_value(lookup_rule_row, lookup_df, 'is_active')
            
            # Skip inactive rows (they shouldn't be here, but double-check)
            if not is_active:
                inactive_rules_count += 1
                continue

            active_rules_count += 1

            # Create match condition for this rule - now using the Row directly
            try:
                match_condition = create_match_condition(source_col, lookup_rule_row, rule.from_type, rule.locale, lookup_df)
            except Exception as e:
                # Skip this rule and continue
                continue

            # Get target value and behavior
            target_value = get_lookup_row_value(lookup_rule_row, lookup_df, "tgt_value_string")
            match_kind = get_lookup_row_value(lookup_rule_row, lookup_df, "match_kind")

            # Set no_match_behavior from first rule (should be consistent across rule group)
            if no_match_behavior is None:
                no_match_behavior = get_lookup_row_value(lookup_rule_row, lookup_df, "no_match_behavior")
                default_value = get_lookup_row_value(lookup_rule_row, lookup_df, "to_default")
            
            # Handle DEFAULT match_kind specially
            if match_kind == "DEFAULT":
                default_value = target_value
                continue
            
            # Build CASE WHEN expression
            if case_expr is None:
                case_expr = F.when(match_condition, lit(target_value))
            else:
                case_expr = case_expr.when(match_condition, lit(target_value))
        
        # Handle final ELSE clause based on no_match_behavior
        if no_match_behavior == "PASS_THROUGH":
            if case_expr is not None:
                final_expr = case_expr.otherwise(source_col)
            else:
                final_expr = source_col
        elif no_match_behavior == "DEFAULT":
            try:
                if case_expr is not None:
                    final_expr = case_expr.otherwise(lit(default_value))
                else:
                    final_expr = lit(default_value)
            except Exception as e:
                raise
        elif no_match_behavior == "ERROR":
            # For ERROR behavior, we'll add a validation column instead of failing immediately
            # This allows the user to check for unmatched values
            validation_col_name = f"{rule.column.replace('.', '_')}_lookup_valid"
            if case_expr is not None:
                validation_expr = case_expr.isNotNull()
                final_expr = case_expr.otherwise(lit(None))
            else:
                validation_expr = lit(False)
                final_expr = lit(None)
            df = df.withColumn(validation_col_name, validation_expr)
        else:
            # Default behavior: use default value
            if case_expr is not None:
                final_expr = case_expr.otherwise(lit(default_value))
            else:
                final_expr = lit(default_value)

        # Apply the transformation
        try:
            result_df = df.withColumn(rule.column, final_expr)
        except Exception as e:
            raise
        
        # Calculate transformation statistics
        total_rows = df.count()
        
        # Count how many rows would be transformed (have matching rules)
        transformed_count = 0
        if case_expr is not None:
            temp_df = df.withColumn("_temp_match", case_expr.isNotNull())
            transformed_count = temp_df.filter(col("_temp_match") == True).count()
        
        transformation_percentage = (transformed_count / total_rows * 100) if total_rows > 0 else 0
        
        # Count validation errors if ERROR behavior
        validation_errors = 0
        if no_match_behavior == "ERROR":
            validation_col_name = f"{rule.column.replace('.', '_')}_lookup_valid"
            validation_errors = result_df.filter(col(validation_col_name) == False).count()
        
        return result_df, {
            "column": rule.column,
            "source_system": rule.source_system,
            "source_table": rule.source_table,
            "source_column": rule.source_column,
            "to_entity_name": rule.to_entity_name,
            "to_enum_name": rule.to_enum_name,
            "status": "completed",
            "total_rows": total_rows,
            "transformed_rows": transformed_count,
            "transformation_percentage": transformation_percentage,
            "rules_applied": lookup_count,
            "no_match_behavior": no_match_behavior,
            "validation_errors": validation_errors,
            "locale": rule.locale
        }
        
    except Exception as e:
        return df, {
            "column": rule.column,
            "source_system": rule.source_system,
            "source_table": rule.source_table,
            "source_column": rule.source_column,
            "to_entity_name": rule.to_entity_name,
            "to_enum_name": rule.to_enum_name,
            "status": "error",
            "reason": f"Transformation failed: {str(e)}"
        }


def apply_lookups(df: DataFrame, lookup_spec: LookupSpec, aliased_dfs: Dict[str, DataFrame]) -> Tuple[DataFrame, Dict[str, Any]]:
    """
    Apply all MCDS lookup transformations to the DataFrame.
    
    Args:
        df: Input DataFrame
        lookup_spec: MCDS lookup transformation specification
        aliased_dfs: Dictionary of alias -> DataFrame mappings from DQF tables collection
    
    Returns:
        Tuple of (transformed_dataframe, lookup_summary)
    """
    result_df = df
    transformation_reports = []

    try:
        # Use the lookup table alias from the spec
        lookup_table_alias = lookup_spec.lookup_table_alias

        # Load the MCDS lookup table
        lookup_df = load_lookup_table(lookup_table_alias, aliased_dfs, lookup_spec.effective_datetime)

        # Apply each transformation rule
        for rule in lookup_spec.transformations:
            # Check if this rule has its own lookup table alias
            if rule.lookup_table_alias:
                rule_lookup_df = load_lookup_table(rule.lookup_table_alias, aliased_dfs, lookup_spec.effective_datetime)
            else:
                rule_lookup_df = lookup_df
            
            result_df, report = apply_lookup_transformation(result_df, rule, rule_lookup_df)
            transformation_reports.append(report)
        
        # Compile summary
        total_transformations = len(lookup_spec.transformations)
        completed_transformations = len([r for r in transformation_reports if r.get("status") == "completed"])
        skipped_transformations = len([r for r in transformation_reports if r.get("status") == "skipped"])
        error_transformations = len([r for r in transformation_reports if r.get("status") == "error"])
        
        # Count validation errors across all transformations
        total_validation_errors = sum(r.get("validation_errors", 0) for r in transformation_reports)
        
        # Determine overall status
        if error_transformations > 0:
            overall_status = "partial" if completed_transformations > 0 else "failed"
        elif total_validation_errors > 0:
            overall_status = "completed_with_errors"
        elif completed_transformations > 0:
            overall_status = "completed"
        else:
            overall_status = "completed"  # All skipped is still considered completed
        
        summary = {
            "lookup_table": lookup_table_alias,  # Use the lookup table alias
            "total_transformations": total_transformations,
            "completed_transformations": completed_transformations,
            "skipped_transformations": skipped_transformations,
            "error_transformations": error_transformations,
            "total_validation_errors": total_validation_errors,
            "transformation_reports": transformation_reports,
            "overall_status": overall_status,
            "effective_datetime": lookup_spec.effective_datetime
        }
        
        return result_df, summary
        
    except Exception as e:
        # Return original DataFrame with error summary
        error_summary = {
            "lookup_table": lookup_spec.lookup_table_alias,
            "total_transformations": len(lookup_spec.transformations),
            "completed_transformations": 0,
            "skipped_transformations": 0,
            "error_transformations": len(lookup_spec.transformations),
            "total_validation_errors": 0,
            "transformation_reports": [],
            "overall_status": "failed",
            "error": str(e),
            "effective_datetime": lookup_spec.effective_datetime
        }
        
        if lookup_spec.fail_on_unmatched:
            raise
        
        return df, error_summary


# ============================================================================
# MAIN QUERY BUILDER
# ============================================================================

def build_dataframe(query_id: str, 
                    spec: DQFSpec, 
                    spark: SparkSession,
                    injections: Optional[Dict[str, DataFrame]] = None,
                    debug: bool = False,
                    debug_sample_n: int = 0,   # reserved for future sample previews
                    ) -> DQFResult:
    """
    Build a DataFrame based on the DQF specification.
    
    Args:
        query_id: Unique identifier for the query (for debugging/logging)
        spec: Complete DQF specification
        spark: SparkSession instance
        injections: Optional dictionary of DataFrames to inject (override) for table aliases
    
    Returns:
        DQFResult containing the resulting DataFrame and metadata
    
    Raises:
        ValueError: If specification is invalid
        RuntimeError: If query execution fails
    """
    recorder = DebugRecorder(enabled=debug, sample_n=debug_sample_n)

    with injected_sources(injections):
        try:
            # Validate specification
            validate_dqf_spec(spec)
            
            # Load all table sources and prefix columns with table aliases
            aliased_dfs = {}
            # Get default workspace and lakehouse IDs from spec for view loading
            default_workspace_id = spec.defaultWorkspaceId
            default_lakehouse_id = spec.defaultLakehouseId
            
            for table_spec in spec.tables:
                df = load_table_source(table_spec, spark, 
                                     workspace_id=default_workspace_id,
                                     lakehouse_id=default_lakehouse_id)
                # Apply table-level filters if specified (before prefixing to use original column names)
                if table_spec.filter_condition:
                    df = apply_table_filter(df, table_spec.filter_condition, {table_spec.alias: df})
                # Apply HWM filter
                if table_spec.filter_hwm_condition:
                    df = apply_table_filter(df, table_spec.filter_hwm_condition, {table_spec.alias: df})
                
                # Prefix all columns with table alias
                prefixed_columns = [col(c).alias(f"{table_spec.alias}.{c}") for c in df.columns]

                df_prefixed = df.select(*prefixed_columns)
                aliased_dfs[table_spec.alias] = df_prefixed
            
            # Determine starting DataFrame
            if spec.joins:
                # Start with the leftmost table in the first join
                current_alias = spec.joins[0].left
                result_df = aliased_dfs[current_alias]
            else:
                # No joins, start with the first table
                current_alias = spec.tables[0].alias
                result_df = aliased_dfs[current_alias]                

            # 1. Set initial current DataFrame reference
            update_current_reference(aliased_dfs, result_df)
            recorder.capture("Step 1: Initial DataFrame", result_df)

            # 2. Apply joins in sequence
            if spec.joins:
                for join_spec in spec.joins:
                    right_df = aliased_dfs[join_spec.right]
                    # Update aliased_dfs to include current result
                    aliased_dfs[current_alias] = result_df
                    update_current_reference(aliased_dfs, result_df)  # Update current reference
                    result_df = apply_join(result_df, right_df, join_spec, aliased_dfs)
                    # Keep the left alias as the working alias
                    current_alias = join_spec.left
                    # Update current reference after join
                    update_current_reference(aliased_dfs, result_df)
                recorder.capture("Step 2: After Joins", result_df)
            
            # 3. Apply WHERE conditions
            if spec.where:
                result_df = apply_where_conditions(result_df, spec.where, aliased_dfs)
                update_current_reference(aliased_dfs, result_df)  # Update current reference
                recorder.capture("Step 3: After WHERE", result_df)
            
            # 4. Apply transformations (add/modify columns)
            if spec.transform:
                result_df = apply_transformations(result_df, spec.transform, aliased_dfs)
                update_current_reference(aliased_dfs, result_df)  # Update current reference
                recorder.capture("Step 4: After Transformations", result_df)

            # 5. Apply aggregations
            if spec.aggregate:
                result_df = apply_aggregations(result_df, spec.aggregate, aliased_dfs)
                update_current_reference(aliased_dfs, result_df)  # Update current reference
                recorder.capture("Step 5: After Aggregations", result_df)

            # 6. Apply selections (choose output columns)
            if spec.select:           
                result_df = apply_selections(result_df, spec.select, aliased_dfs)
                update_current_reference(aliased_dfs, result_df)  # Update current reference
                recorder.capture("Step 6: After Selections", result_df)

            # 7. Apply lookup transformations
            lookup_summary = None
            if spec.lookup:
                result_df, lookup_summary = apply_lookups(result_df, spec.lookup, aliased_dfs)
                update_current_reference(aliased_dfs, result_df)  # Update current reference
                recorder.capture("Step 7: After Lookups", result_df)
            
            # 8. Apply object extractions (create struct/json/map objects from selected columns)
            # This happens after select and before masking so objects contain original (unmasked) values
            if spec.extract_objects:
                result_df = apply_extract_objects(result_df, spec.extract_objects, aliased_dfs)
                update_current_reference(aliased_dfs, result_df)  # Update current reference
                recorder.capture("Step 8: After Object Extractions", result_df)
            
            # 9. Apply data masking
            # Masking happens after object extraction so extracted objects contain original values
            # while remaining columns are masked
            masking_summary = None
            if spec.masking:
                result_df, masking_summary = apply_masking(result_df, spec.masking, aliased_dfs)
                update_current_reference(aliased_dfs, result_df)  # Update current reference
                recorder.capture("Step 9: After Masking", result_df)

            # 10. Apply repartitioning
            if spec.repartition:
                result_df = apply_repartition(result_df, spec.repartition)
                update_current_reference(aliased_dfs, result_df)  # Update current reference
                recorder.capture("Step 10: After Repartitioning", result_df)
            
            # 11. Apply limit
            if spec.limit:
                result_df = result_df.limit(spec.limit)
                update_current_reference(aliased_dfs, result_df)  # Update current reference
                recorder.capture("Step 11: After Limit", result_df)
            
            # 12. Apply validations (final step)
            validation_summary = None
            if spec.validation:
                result_df, validation_summary = apply_validations(result_df, spec.validation)
  
            recorder.capture("final", result_df)

            # Calculate metadata
            try:
                row_count = result_df.count()
            except Exception:
                row_count = -1  # Count failed, indicate unknown
            
            column_count = len(result_df.columns)
            execution_plan = result_df.explain(extended=False) or "Plan unavailable"
            
            # Calculate new HWM value using source table DataFrames
            hwm_value = calculate_hwm_value(spec, aliased_dfs)

            # print("DQF Query Build Complete====================")
            # print(recorder.steps)  
            
            return DQFResult(
                dataframe=result_df,
                row_count=row_count,
                column_count=column_count,
                execution_plan=execution_plan,
                hwm_value=hwm_value,
                lookup_summary=lookup_summary,
                masking_summary=masking_summary,
                validation_summary=validation_summary,
                debug_steps=recorder.get_intermediates()
            )
            
        except Exception as e:
            raise RuntimeError(f"Failed to build DataFrame for query '{query_id}': {str(e)}") from e

# ============================================================================
# Safely load payload dictionary from json string in Fabric
# ============================================================================

def safe_parse_dqf_json_string(json_string):
    """Safely parse DQF JSON string from notebook parameters."""
    if not json_string or not isinstance(json_string, str):
        raise ValueError("Input must be a non-empty string")
    
    json_string = json_string.strip()
    
    try:
        # Try parsing as-is first
        return json.loads(json_string)
    except json.JSONDecodeError:
        # Clean control characters and retry
        cleaned = json_string.replace('\n', '\\n').replace('\t', '\\t').replace('\r', '\\r')
        # Remove other problematic control characters
        cleaned = re.sub(r'[\x00-\x08\x0B\x0C\x0E-\x1F\x7F-\x9F]', ' ', cleaned)
        return json.loads(cleaned) 

# ============================================================================
# CONVENIENCE FUNCTIONS
# ============================================================================

def simple_query(table_name: str, columns: Optional[List[str]] = None, 
                 where_condition: Optional[Dict[str, Any]] = None,
                 limit: Optional[int] = None, spark: Optional[SparkSession] = None) -> DataFrame:
    """
    Simple convenience function for basic table queries.
    
    Args:
        table_name: Name of the table to query
        columns: List of column names to select (None for all)
        where_condition: Optional WHERE condition
        limit: Optional row limit
        spark: SparkSession instance (if None, will try to get from current context)
    
    Returns:
        DataFrame with query results
    """
    if spark is None:
        from pyspark.sql import SparkSession
        spark = SparkSession.getActiveSession()
        if spark is None:
            raise ValueError("No active SparkSession found. Please provide a SparkSession instance.")
    
    # Build select specifications
    select_specs = None
    if columns:
        # Prefix columns with table alias since all columns are now prefixed
        select_specs = [SelectSpec(expr={"col": f"t1.{col}"}) for col in columns]
    
    # Build DQF specification
    spec = DQFSpec(
        tables=[TableSpec(alias="t1", identifier=table_name, kind="table")],
        select=select_specs,
        where=[where_condition] if where_condition else None,
        limit=limit
    )
    
    result = build_dataframe("simple_query", spec, spark)
    return result.dataframe

def join_tables(left_table: str, right_table: str, join_condition: Dict[str, Any],
                join_type: str = "inner", spark: Optional[SparkSession] = None) -> DataFrame:
    """
    Simple convenience function for joining two tables.
    
    Args:
        left_table: Name of the left table
        right_table: Name of the right table
        join_condition: Join condition predicate
        join_type: Type of join ("inner", "left", "right", "full")
        spark: SparkSession instance (if None, will try to get from current context)
    
    Returns:
        DataFrame with join results
    """
    if spark is None:
        from pyspark.sql import SparkSession
        spark = SparkSession.getActiveSession()
        if spark is None:
            raise ValueError("No active SparkSession found. Please provide a SparkSession instance.")
    
    spec = DQFSpec(
        tables=[
            TableSpec(alias="l", identifier=left_table, kind="table"),
            TableSpec(alias="r", identifier=right_table, kind="table")
        ],
        joins=[JoinSpec(left="l", right="r", on=[join_condition], type=join_type)]
    )
    
    result = build_dataframe("join_query", spec, spark)
    return result.dataframe

def filter_nulls_from_array(df: DataFrame, column_name: str) -> DataFrame:
    """
    Remove null elements from an array column.
    
    Args:
        df: Input DataFrame
        column_name: Name of the array column to filter
    
    Returns:
        DataFrame with nulls removed from the array column
    """
    return df.withColumn(
        column_name,
        F.filter(safe_col(column_name), lambda x: x.isNotNull())
    )


# ============================================================================
# HELPER FUNCTIONS FOR BACKWARD COMPATIBILITY
# ============================================================================

def convert_legacy_spec(legacy_spec: Dict[str, Any]) -> DQFSpec:
    """
    Convert legacy specification format to new DQFSpec format.
    This maintains backward compatibility with existing code.
    """

    # Convert tables
    tables = []
    for table_info in legacy_spec.get("tables", []):
        # Handle filter/filter_condition - could be single condition or list of conditions
        # Support both "filter" and "filter_condition" for backward compatibility
        filter_condition = table_info.get("filter") or table_info.get("filter_condition")
        if filter_condition is not None:
            # If it's a list, check if it has Sequence/Conjunction format or simple format
            if isinstance(filter_condition, list):
                if len(filter_condition) == 0:
                    # Empty list becomes None (no filter)
                    filter_condition = None
                elif len(filter_condition) == 1:
                    # Single condition - extract the condition (remove Sequence/Conjunction metadata)
                    condition = filter_condition[0]
                    if "Sequence" in condition or "Conjunction" in condition:
                        # Remove metadata fields, keep only the predicate
                        filter_condition = {k: v for k, v in condition.items() 
                                          if k not in ["Sequence", "Conjunction"]}
                    else:
                        filter_condition = condition
                elif len(filter_condition) > 1:
                    # Multiple conditions - sort by Sequence if present, then combine with AND
                    conditions = filter_condition.copy()
                    
                    # Sort by Sequence if present
                    if all("Sequence" in cond for cond in conditions):
                        conditions.sort(key=lambda x: x["Sequence"])
                    
                    # Remove metadata and combine with AND
                    cleaned_conditions = []
                    for condition in conditions:
                        if "Sequence" in condition or "Conjunction" in condition:
                            # Remove metadata fields, keep only the predicate
                            cleaned_condition = {k: v for k, v in condition.items() 
                                               if k not in ["Sequence", "Conjunction"]}
                            cleaned_conditions.append(cleaned_condition)
                        else:
                            cleaned_conditions.append(condition)
                    
                    # Combine with AND logic
                    combined_condition = cleaned_conditions[0]
                    for condition in cleaned_conditions[1:]:
                        combined_condition = {
                            "op": "and",
                            "left": combined_condition,
                            "right": condition
                        }
                    filter_condition = combined_condition
        
        # Handle filter_hwm_condition - could also be single condition or list
        filter_hwm_condition = table_info.get("filter_hwm_condition")
        if filter_hwm_condition is not None:
            # If it's a list, combine with AND logic
            if isinstance(filter_hwm_condition, list):
                if len(filter_hwm_condition) == 0:
                    # Empty list becomes None (no filter)
                    filter_hwm_condition = None
                elif len(filter_hwm_condition) == 1:
                    filter_hwm_condition = filter_hwm_condition[0]
                elif len(filter_hwm_condition) > 1:
                    # Combine multiple conditions with AND
                    combined_hwm_condition = filter_hwm_condition[0]
                    for condition in filter_hwm_condition[1:]:
                        combined_hwm_condition = {
                            "op": "and",
                            "left": combined_hwm_condition,
                            "right": condition
                        }
                    filter_hwm_condition = combined_hwm_condition
        
        # Extract HWM fields
        hwm_column_name = table_info.get("hwmColumnName")
        hwm_current_value = table_info.get("hwmCurrentValue")
        
        table_spec = TableSpec(
            alias=table_info["alias"],
            identifier=table_info["identifier"],
            kind=table_info["kind"],
            columns=table_info.get("columns"),
            filter_condition=filter_condition,
            filter_hwm_condition=filter_hwm_condition,
            hwm_column_name=hwm_column_name,
            hwm_current_value=hwm_current_value
        )
        tables.append(table_spec)
    
    # Convert joins
    joins = None
    if "joins" in legacy_spec:
        joins = []
        for join_info in legacy_spec["joins"]:
            join_spec = JoinSpec(
                left=join_info["left"],
                right=join_info["right"],
                on=join_info["on"],
                type=join_info.get("type", "inner"),
                hints=join_info.get("hints")
            )
            joins.append(join_spec)
    
    # Convert select
    select = None
    if "select" in legacy_spec:
        select = []
        for sel_info in legacy_spec["select"]:
            select_spec = SelectSpec(
                expr=sel_info["expr"],
                alias=sel_info.get("as")
            )
            select.append(select_spec)
    
    # Convert transform
    transform = None
    if "transform" in legacy_spec:
        transform = []
        for trans_info in legacy_spec["transform"]:
            transform_spec = TransformSpec(
                expr=trans_info["expr"],
                alias=trans_info["as"]
            )
            transform.append(transform_spec)
    
    # Convert repartition
    repartition = None
    if "repartition" in legacy_spec:
        rp_info = legacy_spec["repartition"]
        repartition = RepartitionSpec(
            num=rp_info.get("num"),
            columns=rp_info.get("columns")
        )
    
    # Convert aggregate
    aggregate = None
    if "aggregate" in legacy_spec:
        agg_info = legacy_spec["aggregate"]
        aggregate = AggregationSpec(
            group_by=agg_info.get("group_by"),
            aggregations=agg_info.get("aggregations", []),
            having=agg_info.get("having"),
            group_by_all=agg_info.get("group_by_all")  # Support new parameter
        )
    
    # Convert extract_objects
    extract_objects = None
    if "extract_objects" in legacy_spec:
        extract_info = legacy_spec["extract_objects"]
        if "extractions" in extract_info:
            extractions = []
            for extraction_data in extract_info["extractions"]:
                extraction_rule = ExtractObjectRule(
                    object_alias=extraction_data["object_alias"],
                    columns=extraction_data.get("columns", []),
                    column=extraction_data.get("column"),  # Support new column attribute for base type
                    object_type=extraction_data.get("object_type", "struct"),
                    filter_condition=extraction_data.get("filter_condition"),
                    wrap_in_array=extraction_data.get("wrap_in_array"),
                    array_sorts=extraction_data.get("array_sorts"),
                    distinct=extraction_data.get("distinct")
                )
                extractions.append(extraction_rule)
            extract_objects = ExtractObjectSpec(extractions=extractions)
    
    # Convert lookup (if present)
    lookup = None
    if "lookup" in legacy_spec:
        lookup_info = legacy_spec["lookup"]
        if lookup_info:
            # Convert lookup transformations
            transformations = []
            if "transformations" in lookup_info:
                for trans_info in lookup_info["transformations"]:
                    lookup_rule = LookupRule(
                        source_system=trans_info.get("source_system", ""),
                        source_table=trans_info.get("source_table", ""),
                        source_column=trans_info.get("source_column", ""),
                        column=trans_info.get("column", ""),
                        to_entity_name=trans_info.get("to_entity_name", ""),
                        to_enum_name=trans_info.get("to_enum_name", ""),
                        from_type=trans_info.get("from_type", "string"),
                        locale=trans_info.get("locale"),
                        lookup_table_alias=trans_info.get("lookup_table_alias")
                    )
                    transformations.append(lookup_rule)
            
            lookup = LookupSpec(
                lookup_table_alias=lookup_info.get("lookup_table_alias", ""),
                transformations=transformations,
                fail_on_unmatched=lookup_info.get("fail_on_unmatched", False),
                effective_datetime=lookup_info.get("effective_datetime")
            )
    
    # Convert masking (if present)
    masking = None
    if "masking" in legacy_spec:
        masking_info = legacy_spec["masking"]
        if masking_info:
            rules = []
            if "rules" in masking_info:
                for rule_info in masking_info["rules"]:
                    masking_rule = MaskingRule(
                        column=rule_info.get("column", ""),
                        masking_function=rule_info.get("masking_function", "default"),
                        encrypt=rule_info.get("encrypt", True),
                        options=rule_info.get("options")
                    )
                    rules.append(masking_rule)
            
            masking = MaskingSpec(
                rules=rules,
                encryption_key=masking_info.get("encryption_key"),
                encryption_method=masking_info.get("encryption_method", "AES"),
                store_encrypted=masking_info.get("store_encrypted", True),
                encrypted_column_name=masking_info.get("encrypted_column_name", "encrypted_data")
            )
    
    # Convert validation (if present)
    validation = None
    if "validation" in legacy_spec:
        validation_info = legacy_spec["validation"]
        if validation_info:
            rules = []
            if "rules" in validation_info:
                for rule_info in validation_info["rules"]:
                    validation_rule = ValidationRule(
                        column=rule_info.get("column", ""),
                        rule_type=rule_info.get("rule_type", "enum"),
                        allowed_values=rule_info.get("allowed_values"),
                        min_value=rule_info.get("min_value"),
                        max_value=rule_info.get("max_value"),
                        pattern=rule_info.get("pattern"),
                        custom_function=rule_info.get("custom_function"),
                        action=rule_info.get("action", "flag"),
                        replacement_value=rule_info.get("replacement_value")
                    )
                    rules.append(validation_rule)
            
            validation = ValidationSpec(
                rules=rules,
                summary_mode=validation_info.get("summary_mode", "detailed"),
                fail_on_violations=validation_info.get("fail_on_violations", False)
            )
    
    return DQFSpec(
        tables=tables,
        joins=joins,
        select=select,
        transform=transform,
        where=legacy_spec.get("where"),
        extract_objects=extract_objects,
        aggregate=aggregate,
        repartition=repartition,
        limit=legacy_spec.get("limit"),
        lookup=lookup,
        masking=masking,
        validation=validation,
        targetTableName=legacy_spec.get("targetTableName"),
        businessKey=legacy_spec.get("businessKey"),
        deletedFlag=legacy_spec.get("deletedFlag"),
        sourceSystem=legacy_spec.get("sourceSystem"),
        defaultWorkspaceId=legacy_spec.get("defaultWorkspaceId"),    # Optional default workspace ID
        defaultLakehouseId=legacy_spec.get("defaultLakehouseId")     # Optional default lakehouse ID
    )

# Legacy function for backward compatibility
def build_dataframe_legacy(query_id: str,
                    legacy_spec: Dict[str, Any], 
                    spark: SparkSession, 
                    injections: Optional[Dict[str, DataFrame]] = None,
                    debug: bool = False,
                    debug_sample_n: int = 0,   # reserved for future sample previews
                    ) ->  DQFResult:
    """
    Legacy wrapper function that maintains backward compatibility.
    Converts legacy spec format and returns just the DataFrame.
    """
    spec = convert_legacy_spec(legacy_spec)
    result = build_dataframe(query_id, spec, spark, injections, debug, debug_sample_n)
    return result


# ============================================================================
# EXPORTS
# ============================================================================

__all__ = [
    # Core types
    'DQFSpec', 'TableSpec', 'JoinSpec', 'SelectSpec', 'TransformSpec', 'RepartitionSpec', 'AggregationSpec', 'DQFResult',
    'ValidationRule', 'ValidationSpec', 'LookupRule', 'LookupSpec', 'MaskingRule', 'MaskingSpec',
    # Main functions
    'build_dataframe', 'simple_query', 'join_tables',
    # Functional utilities
    'pipe', 'compose',
    # Expression evaluation
    'resolve_expression', 'evaluate_predicate', 'create_literal_expression', 'resolve_aggregation_expression',
    # Lookup functions
    'load_lookup_table', 'apply_lookup_transformation', 'apply_lookups',
    'convert_source_value_to_type', 'create_match_condition',
    # Data masking
    'apply_masking', 'mask_default', 'mask_partial', 'mask_email', 'mask_phone', 'mask_credit_card', 'mask_hash', 'mask_custom', 'MASKING_FUNCTIONS',
    # Validation functions
    'validate_enum_column', 'validate_range_column', 'apply_validations',
    # Validation
    'validate_dqf_spec', 'validate_table_spec', 'validate_join_spec', 'validate_aggregation_spec',
    # DataFrame operations (for testing)
    'load_table_source', 'apply_table_filter', 'apply_transformations', 
    'apply_selections', 'apply_where_conditions', 'apply_repartition', 'apply_join', 'apply_aggregations',
    # HWM utilities
    'calculate_hwm_value', 'calculate_table_hwm_value',
    # Legacy compatibility
    'build_dataframe_legacy', 'convert_legacy_spec'
]