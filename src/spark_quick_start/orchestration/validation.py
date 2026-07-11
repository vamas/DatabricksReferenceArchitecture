"""
validation.py — DataFrame and schema validation utilities.

Contains: has_data, assert_no_dups, schema_to_primitive_map,
    compare_schemas_primitive_ignore_order.
Does NOT contain: platform-specific code, Delta merge logic,
    or any import from spark_load_orchestration.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple

import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pyspark.sql.types import ArrayType, MapType, StructField, StructType

from spark_quick_start.orchestration.models import Constants


def has_data(df: DataFrame) -> bool:
    """Return True if the DataFrame contains at least one row (uses take(1))."""
    return len(df.take(1)) > 0


def _base_type_str(field_: StructField) -> str:
    dt = field_.dataType
    if isinstance(dt, (StructType, ArrayType, MapType)):
        raise ValueError(
            f"Complex type not supported in schema comparison for '{field_.name}': {dt.simpleString()}"
        )
    return dt.simpleString()


def schema_to_primitive_map(schema: StructType, case_insensitive: bool = True) -> Dict[str, str]:
    """Return a ``{column_name: type_string}`` map of all primitive fields in *schema*."""
    result: Dict[str, str] = {}
    for f in schema.fields:
        key = f.name.lower() if case_insensitive else f.name
        if key in result:
            raise ValueError(f"Duplicate column after case-normalisation: '{f.name}'")
        result[key] = _base_type_str(f)
    return result


def compare_schemas_primitive_ignore_order(
    actual: StructType,
    expected: StructType,
    case_insensitive: bool = True,
) -> Tuple[bool, Dict[str, Any]]:
    """Compare two StructType schemas for compatibility, ignoring column order.

    Returns:
        (ok, report) — *ok* is True when schemas match exactly.
        *report* has keys ``"missing"``, ``"extra"``, ``"type_mismatches"``.
    """
    a = schema_to_primitive_map(actual, case_insensitive)
    e = schema_to_primitive_map(expected, case_insensitive)

    missing = sorted(set(e) - set(a))
    extra = sorted(set(a) - set(e))
    type_mismatches = [
        {"column": k, "expected": e[k], "actual": a[k]}
        for k in sorted(set(a) & set(e))
        if a[k] != e[k]
    ]
    ok = not (missing or extra or type_mismatches)
    return ok, {"missing": missing, "extra": extra, "type_mismatches": type_mismatches}


def assert_no_dups(
    df: DataFrame,
    source_label: str,
    key_columns: Optional[List[str]] = None,
    sample_n: int = 5,
    serverless: bool = False,
) -> None:
    """Raise ValueError if *df* has duplicate rows on *key_columns*.

    Args:
        df: DataFrame to check.
        source_label: Human-readable label used in the error message.
        key_columns: Columns to check. Defaults to the hardcoded ``Constants.COL_*`` names
            (scdRowKey, scdVersion, scdSourceSystem). Callers using a custom
            ``ColumnNamingPolicy`` MUST pass the active column names explicitly — the default
            is policy-unaware and will produce silent wrong results if columns have been renamed.
        sample_n: Number of duplicate key examples to include in the error.
        serverless: When True, skips DataFrame caching (not supported on Databricks Serverless /
            Spark Connect). When False (default), caches to avoid scanning the duplicate-key
            result twice.
    """
    if key_columns is None:
        key_columns = [Constants.COL_ROW_KEY, Constants.COL_VERSION, Constants.COL_SOURCE_SYSTEM]

    dup_keys = (
        df.groupBy(key_columns)
        .count()
        .filter(F.col("count") > 1)
        .withColumnRenamed("count", "dup_count")
    )

    if not serverless:
        dup_keys = dup_keys.cache()

    dup_count = dup_keys.count()
    if dup_count == 0:
        if not serverless:
            dup_keys.unpersist()
        return

    samples = dup_keys.limit(sample_n).collect()
    if not serverless:
        dup_keys.unpersist()
    lines = (
        [f"Duplicate records in '{source_label}'.",
         f"Key columns: {key_columns}",
         f"Duplicate key groups: {dup_count}"]
        + [str(r.asDict()) for r in samples]
    )
    raise ValueError("\n".join(lines))
