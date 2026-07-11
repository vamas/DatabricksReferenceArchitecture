"""
load_pipeline.py — EDW load pipeline functions.

Contains: validate_and_merge_staging_tables, load_staged_dataframe,
    load_target_dataframe, execute_scd_merge,
    execute_scd_append, capture_merge_statistics, get_high_watermark,
    log_runtime.
Does NOT contain: staging orchestration, platform-specific code,
    or any import from spark_load_orchestration.

Usage::

    from spark_quick_start.orchestration.load_pipeline import (
        load_staged_dataframe, execute_scd_merge, get_high_watermark,
    )
"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from functools import reduce as _reduce
from typing import Any, Callable, Dict, List, Optional, Tuple

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, lit
from pyspark.sql.types import StructType

from spark_quick_start.orchestration.models import Constants, SCDContext
from spark_quick_start.adapters.platform_adapter import PlatformAdapter
from spark_quick_start.orchestration.validation import compare_schemas_primitive_ignore_order

__all__ = [
    "validate_and_merge_staging_tables",
    "load_staged_dataframe",
    "load_target_dataframe",
    "execute_scd_merge",
    "execute_scd_append",
    "capture_merge_statistics",
    "get_high_watermark",
    "log_runtime",
]


def validate_and_merge_staging_tables(
    spark: SparkSession,
    table_paths: List[str],
    expected_schema_json: Dict[str, Any],
    staging_table_path: str,
    adapter: PlatformAdapter,
    logger: Any,
) -> None:
    """Validate each staging table against the expected schema, then merge into one Delta path.

    Raises:
        TypeError: list of schema-mismatch messages if any table fails validation.
    """
    expected_schema = StructType.fromJson(expected_schema_json)
    errors: List[str] = []

    for path in table_paths:
        actual = adapter.read_delta(spark, path).schema
        actual = StructType([f for f in actual.fields if f.name not in Constants.EXCLUDE_COLUMNS])
        ok, report = compare_schemas_primitive_ignore_order(actual, expected_schema)
        if not ok:
            errors.append(f"Schema mismatch for '{path}': {report}")

    if errors:
        raise TypeError(errors)

    dfs = [adapter.read_delta(spark, p) for p in table_paths]
    merged_df = _reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs)

    expected_column_order = [
        f.name for f in expected_schema.fields
        if f.name not in Constants.EXCLUDE_COLUMNS and f.name in merged_df.columns
    ]
    merged_df = merged_df.select(*expected_column_order)

    adapter.write_delta_overwrite(merged_df, staging_table_path, overwrite_schema=True)

    logger.info(f"✓ {len(table_paths)} staging table(s) merged into: {staging_table_path}")
    logger.info(f"  Column order enforced: {', '.join(expected_column_order)}")

def load_staged_dataframe(
    spark: SparkSession,
    staging_table_path: str,
    adapter: PlatformAdapter,
    logger: Any,
) -> DataFrame:
    """Read the merged staging Delta table and strip technical orchestration columns."""
    df = adapter.read_delta(spark, staging_table_path)
    for col_name in Constants.EXCLUDE_COLUMNS:
        if col_name in df.columns:
            df = df.drop(col_name)
    logger.info(f"Staged data loaded — {len(df.columns)} columns")
    return df


def load_target_dataframe(
    spark: SparkSession,
    scd_ctx: SCDContext,
    target_table: str,
    adapter: PlatformAdapter,
    logger: Any,
) -> Tuple[Any, Optional[DataFrame]]:
    """Read current-flag records from the Silver Delta table."""
    if not adapter.delta_table_exists(spark, target_table):
        logger.warning(f"Target table does not exist yet: {target_table}")
        return None, None

    dt = adapter.resolve_delta_table(spark, target_table)
    silver_df = dt.toDF().filter(
        col(scd_ctx.current_flag_column) == scd_ctx.current_flag_value
    )
    logger.info("Target table loaded.")
    return dt, silver_df


def _build_merge_condition(scd_ctx: SCDContext) -> str:
    """Build the MERGE ON condition string shared by SCD merge and append operations."""
    bk = scd_ctx.business_key_column
    cond = (
        f"tgt.`{bk}` = src.`{bk}` "
        f"AND tgt.`{scd_ctx.source_system_column}` = src.`{scd_ctx.source_system_column}`"
    )
    if scd_ctx.scd_type == "scd2":
        cond += f" AND tgt.`{scd_ctx.version_column}` = src.`{scd_ctx.version_column}`"
        # Only match ACTIVE rows (currentFlag=Y). Closed-out rows (N) must never be matched
        # again — without this guard, "new" candidates with scdVersion=1 accidentally match
        # previously closed-out scdVersion=1 rows, producing MATCHED UPDATEs instead of
        # NOT MATCHED INSERTs and causing an infinite close-out cycle.
        cond += f" AND tgt.`{scd_ctx.current_flag_column}` = '{scd_ctx.current_flag_value}'"
    return cond


def execute_scd_merge(
    spark: SparkSession,
    scd_ctx: SCDContext,
    target_table: str,
    staging_view_name: str,
    adapter: PlatformAdapter,
    logger: Any,
) -> int:
    """Create the target table if absent, then execute SCD MERGE using the DeltaTable API."""
    candidates = spark.table(staging_view_name)

    try:
        if not adapter.delta_table_exists(spark, target_table):
            logger.info(f"Creating target table: {target_table}")
            adapter.write_delta_overwrite(candidates.limit(0), target_table)

        dt = adapter.resolve_delta_table(spark, target_table)
        pre_version = int(dt.history(1).selectExpr("max(version)").collect()[0][0] or -1)
        logger.info(f"Pre-merge version: {pre_version}")

        merge_cond = _build_merge_condition(scd_ctx)

        if scd_ctx.scd_type == "scd2":
            update_set = {
                scd_ctx.current_flag_column: F.col(f"src.{scd_ctx.current_flag_column}"),
                scd_ctx.effective_to_column: F.col(f"src.{scd_ctx.effective_to_column}"),
                scd_ctx.hash_column: F.col(f"src.{scd_ctx.hash_column}"),
                scd_ctx.deleted_flag_column: F.col(f"src.{scd_ctx.deleted_flag_column}"),
            }
        else:  # scd1
            update_set = {c: F.col(f"src.{c}") for c in candidates.columns if not c.startswith("scd")}
            update_set.update({
                scd_ctx.current_flag_column: F.col(f"src.{scd_ctx.current_flag_column}"),
                scd_ctx.effective_from_column: F.col(f"src.{scd_ctx.effective_from_column}"),
                scd_ctx.hash_column: F.col(f"src.{scd_ctx.hash_column}"),
                scd_ctx.deleted_flag_column: F.col(f"src.{scd_ctx.deleted_flag_column}"),
                scd_ctx.version_column: F.col(f"src.{scd_ctx.version_column}"),
            })

        (
            dt.alias("tgt")
            .merge(candidates.alias("src"), merge_cond)
            .whenMatchedUpdate(set=update_set)
            .whenNotMatchedInsertAll()
            .execute()
        )
        return pre_version
    finally:
        spark.catalog.dropTempView(staging_view_name)


def execute_scd_append(
    spark: SparkSession,
    scd_ctx: SCDContext,
    target_table: str,
    staging_view_name: str,
    adapter: PlatformAdapter,
    logger: Any,
) -> int:
    """Like ``execute_scd_merge`` but only inserts new records — no MATCHED clause."""
    candidates = spark.table(staging_view_name)

    try:
        if not adapter.delta_table_exists(spark, target_table):
            logger.info(f"Creating target table: {target_table}")
            adapter.write_delta_overwrite(candidates.limit(0), target_table)

        dt = adapter.resolve_delta_table(spark, target_table)
        pre_version = int(dt.history(1).selectExpr("max(version)").collect()[0][0] or -1)

        merge_cond = _build_merge_condition(scd_ctx)

        (
            dt.alias("tgt")
            .merge(candidates.alias("src"), merge_cond)
            .whenNotMatchedInsertAll()
            .execute()
        )
        return pre_version
    finally:
        spark.catalog.dropTempView(staging_view_name)


def capture_merge_statistics(
    spark: SparkSession,
    target_table: str,
    pre_version: int,
    adapter: PlatformAdapter,
    logger: Any,
) -> Tuple[int, int, int]:
    """Read insert/update/delete counts from Delta table history after a MERGE.

    Returns:
        (inserted, updated, deleted)
    """
    dt = adapter.resolve_delta_table(spark, target_table)
    post_hist = (
        dt.history()
        .where(col("version") > lit(pre_version))
        .where(col("operation") == lit("MERGE"))
        .orderBy(col("version").desc())
    )

    rows = (
        post_hist
        .selectExpr(
            "operationMetrics['numTargetRowsInserted'] as inserted",
            "operationMetrics['numTargetRowsUpdated'] as updated",
            "operationMetrics['numTargetRowsDeleted'] as deleted",
        )
        .selectExpr(
            "cast(coalesce(inserted, '0') as int) as inserted",
            "cast(coalesce(updated, '0') as int) as updated",
            "cast(coalesce(deleted, '0') as int) as deleted",
        )
        .limit(1)
        .collect()
    )
    if not rows:
        logger.warning("No MERGE operation found in Delta history — counts default to 0")
        return 0, 0, 0
    row = rows[0]
    return row.inserted, row.updated, row.deleted


def get_high_watermark(
    spark: SparkSession,
    target_table: str,
    adapter: PlatformAdapter,
    hwm_column: str = "scdEffectiveFrom",
) -> str:
    """Return the maximum watermark column value as a string (empty string if table is empty)."""
    dt = adapter.resolve_delta_table(spark, target_table)
    hwm = dt.toDF().agg({hwm_column: "max"}).collect()[0][0]
    return str(hwm) if hwm is not None else ""


def log_runtime(spark: SparkSession, execution_stage: str, logger: Any) -> None:
    """Log Spark runtime configuration for the given execution stage.

    Compatible with both classic Spark (JVM-backed ``sparkContext``) and
    Spark Connect (Databricks serverless / remote sessions).  When
    ``spark.sparkContext`` is unavailable (Spark Connect raises
    ``PySparkAttributeError``), configuration values are read via
    ``spark.conf.get()`` which is supported on all session types.

    Args:
        spark: Active SparkSession.
        execution_stage: Label identifying the pipeline stage (e.g. "pre-merge").
        logger: Logger instance (standard Python logger or spark_logging equivalent).

    Returns:
        None
    """
    def _conf_get(key: str) -> Optional[str]:
        """Read one config key — works on classic Spark and Spark Connect."""
        try:
            return spark.conf.get(key)
        except Exception:
            return None

    # application_id and app_name require the JVM-backed sparkContext.
    # Fall back gracefully when running under Spark Connect.
    application_id: Optional[str] = None
    app_name: Optional[str] = None
    try:
        application_id = spark.sparkContext.applicationId
        app_name = spark.sparkContext.appName
    except Exception:
        # Spark Connect: sparkContext is not available.
        # spark.conf.get does not expose applicationId or appName,
        # so we leave them as None rather than failing the pipeline.
        pass

    logger.info(json.dumps({
        "execution_stage": execution_stage,
        "utc_time": datetime.now(timezone.utc).isoformat(),
        "spark_application_id": application_id,
        "spark_app_name": app_name,
        "high_concurrency_max": _conf_get("spark.highConcurrency.max"),
        "executor_instances": _conf_get("spark.executor.instances"),
        "executor_cores": _conf_get("spark.executor.cores"),
        "executor_memory": _conf_get("spark.executor.memory"),
    }, indent=2))
