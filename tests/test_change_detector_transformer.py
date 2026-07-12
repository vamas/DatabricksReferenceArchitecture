"""Tests for ChangeDetectorTransformer — run before implementation (TDD)."""
from __future__ import annotations

from pathlib import Path
import sys
from datetime import datetime

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    LongType, StringType, StructField, StructType, TimestampType,
)

# Ensure local src/ is importable in environments without editable installs.
repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

from spark_quick_start.orchestration.transformers.change_detector import ChangeDetectorTransformer
from spark_quick_start.orchestration.transformers.base import LoadContext
from spark_quick_start.orchestration.transformers.state import PipelineState
from spark_quick_start.orchestration.models import (
    GlobalContext, LoggingContext, RuntimeContext, SCDContext, StagingContext,
)


@pytest.fixture(scope="session")
def spark():
    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    return (
        SparkSession.builder
        .master("local[1]")
        .appName("test_change_detector")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )


def _ctx(scd_type="scd2", load_type="Incremental", source_system_from_source=False):
    return LoadContext(
        global_ctx=GlobalContext({
            "entity_name": "Customer", "source_system": "CRM",
            "target_table_path": "/tmp/t", "staging_table_path": "/tmp/s",
            "catalog": "test_catalog",
        }),
        staging_ctx=StagingContext({}),
        scd_ctx=SCDContext({
            "business_key_column": "id",
            "scd_type": scd_type,
            "load_type": load_type,
            "source_system_from_source": source_system_from_source,
        }),
        runtime_ctx=RuntimeContext({
            "correlation_id": "corr-1", "pipeline_name": "p", "application_name": "a",
            "serverless": True,
        }),
        logging_ctx=LoggingContext({}),
    )


_SRC_SCHEMA = StructType([
    StructField("id", StringType(), False),
    StructField("name", StringType(), True),
    StructField("email", StringType(), True),
])

_TGT_SCHEMA = StructType([
    StructField("id", StringType(), False),
    StructField("name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("scdHash", LongType(), True),
    StructField("scdVersion", LongType(), True),
    StructField("scdCurrentFlag", StringType(), True),
    StructField("scdDeletedFlag", StringType(), True),
    StructField("scdEffectiveFrom", TimestampType(), True),
    StructField("scdEffectiveTo", TimestampType(), True),
    StructField("scdSourceSystem", StringType(), True),
    StructField("scdCorrelationId", StringType(), True),
    StructField("scdRowKey", StringType(), True),
])

_T0 = datetime(2024, 1, 1)
_MAX_TS = datetime(2999, 12, 31, 23, 59, 59)


def _empty_target(spark):
    return spark.createDataFrame([], _TGT_SCHEMA)


def _target_row(spark, id_val, name, email, hash_val, version):
    return spark.createDataFrame(
        [(id_val, name, email, hash_val, version, "Y", "N", _T0, _MAX_TS, "CRM", "corr-0", "rk")],
        _TGT_SCHEMA,
    )


# ── Test 1: First load — target empty ────────────────────────────────────────

def test_first_load_empty_target_all_rows_new(spark):
    src = spark.createDataFrame([("1", "Alice", "a@x.com"), ("2", "Bob", "b@x.com")], _SRC_SCHEMA)
    state = PipelineState(df=src, frames={"target": _empty_target(spark)})
    result = ChangeDetectorTransformer()(state, _ctx())
    candidates = result.df

    assert candidates.count() == 2
    rows = {r["id"]: r for r in candidates.collect()}
    assert all(r["scdVersion"] == 1 for r in rows.values())
    assert all(r["_prev_scdVersion"] is None for r in rows.values())
    assert all(r["_change_type"] == "new" for r in rows.values())


# ── Test 2: First load — target None ─────────────────────────────────────────

def test_first_load_none_target_treated_as_first_load(spark):
    src = spark.createDataFrame([("1", "Alice", "a@x.com")], _SRC_SCHEMA)
    state = PipelineState(df=src, frames={"target": None})
    result = ChangeDetectorTransformer()(state, _ctx())
    assert result.df.count() == 1
    assert result.df.first()["_change_type"] == "new"


# ── Test 3: SCD2 changed row ──────────────────────────────────────────────────

def test_scd2_changed_row_emits_one_candidate_with_incremented_version(spark):
    src = spark.createDataFrame([("1", "Alice Updated", "a@x.com")], _SRC_SCHEMA)
    tgt = _target_row(spark, "1", "Alice", "a@x.com", hash_val=999, version=3)
    state = PipelineState(df=src, frames={"target": tgt})

    result = ChangeDetectorTransformer()(state, _ctx())
    candidates = result.df

    assert candidates.count() == 1
    row = candidates.first()
    assert row["_change_type"] == "changed"
    assert row["scdVersion"] == 4
    assert row["_prev_scdVersion"] == 3


# ── Test 4: SCD2 unchanged row → 0 candidates ────────────────────────────────

def test_scd2_unchanged_row_produces_no_candidate(spark):
    src = spark.createDataFrame([("1", "Alice", "a@x.com")], _SRC_SCHEMA)
    t = ChangeDetectorTransformer()

    first = t(PipelineState(df=src, frames={"target": _empty_target(spark)}), _ctx())
    stored_hash = first.df.first()["scdHash"]

    tgt = _target_row(spark, "1", "Alice", "a@x.com", hash_val=stored_hash, version=1)
    result = t(PipelineState(df=src, frames={"target": tgt}), _ctx())
    assert result.df.count() == 0


# ── Test 5: Full-load delete ──────────────────────────────────────────────────

def test_full_load_empty_source_raises_value_error(spark):
    """Full load with empty source aborts with ValueError to prevent mass deletion."""
    src = spark.createDataFrame([], _SRC_SCHEMA)
    tgt = _target_row(spark, "1", "Alice", "a@x.com", hash_val=123, version=2)
    state = PipelineState(df=src, frames={"target": tgt})

    with pytest.raises(ValueError, match="Full load aborted"):
        ChangeDetectorTransformer()(state, _ctx(load_type="Full"))


# ── Test 6: Incremental — absent key produces no candidate ───────────────────

def test_incremental_absent_key_not_deleted(spark):
    src = spark.createDataFrame([], _SRC_SCHEMA)
    tgt = _target_row(spark, "1", "Alice", "a@x.com", hash_val=123, version=2)
    state = PipelineState(df=src, frames={"target": tgt})

    result = ChangeDetectorTransformer()(state, _ctx(load_type="Incremental"))
    assert result.df.count() == 0


# ── Test 7: SCD1 changed → version stays 1 ───────────────────────────────────

def test_scd1_changed_row_version_is_1(spark):
    src = spark.createDataFrame([("1", "Alice Updated", "a@x.com")], _SRC_SCHEMA)
    tgt = _target_row(spark, "1", "Alice", "a@x.com", hash_val=999, version=1)
    state = PipelineState(df=src, frames={"target": tgt})

    result = ChangeDetectorTransformer()(state, _ctx(scd_type="scd1"))
    assert result.df.count() == 1
    row = result.df.first()
    assert row["scdVersion"] == 1
    assert row["_prev_scdVersion"] == 1
    assert row["_change_type"] == "changed"


# ── Test 8: exclude_from_hash ─────────────────────────────────────────────────

def test_exclude_from_hash_column_change_suppressed(spark):
    t = ChangeDetectorTransformer(exclude_from_hash=["email"])
    src_base = spark.createDataFrame([("1", "Alice", "old@x.com")], _SRC_SCHEMA)
    stored_hash = t(
        PipelineState(df=src_base, frames={"target": _empty_target(spark)}), _ctx()
    ).df.first()["scdHash"]

    tgt = _target_row(spark, "1", "Alice", "old@x.com", hash_val=stored_hash, version=1)
    src_changed = spark.createDataFrame([("1", "Alice", "new@x.com")], _SRC_SCHEMA)
    result = t(PipelineState(df=src_changed, frames={"target": tgt}), _ctx())
    assert result.df.count() == 0, "Email-only change must be suppressed when email excluded from hash"


# ── Test 8b: exclude_from_hash via scd_context ────────────────────────────────

def test_exclude_from_hash_via_scd_context(spark):
    """scd_context.exclude_from_hash must suppress changes just like the constructor kwarg."""
    ctx = LoadContext(
        global_ctx=GlobalContext({
            "entity_name": "Customer", "source_system": "CRM",
            "target_table_path": "/tmp/t", "staging_table_path": "/tmp/s",
            "catalog": "test_catalog",
        }),
        staging_ctx=StagingContext({}),
        scd_ctx=SCDContext({
            "business_key_column": "id",
            "scd_type": "scd2",
            "load_type": "Incremental",
            "exclude_from_hash": ["email"],
        }),
        runtime_ctx=RuntimeContext({
            "correlation_id": "corr-1", "pipeline_name": "p", "application_name": "a",
            "serverless": True,
        }),
        logging_ctx=LoggingContext({}),
    )
    t = ChangeDetectorTransformer()
    src_base = spark.createDataFrame([("1", "Alice", "old@x.com")], _SRC_SCHEMA)
    stored_hash = t(
        PipelineState(df=src_base, frames={"target": _empty_target(spark)}), ctx
    ).df.first()["scdHash"]

    tgt = _target_row(spark, "1", "Alice", "old@x.com", hash_val=stored_hash, version=1)
    src_changed = spark.createDataFrame([("1", "Alice", "new@x.com")], _SRC_SCHEMA)
    result = t(PipelineState(df=src_changed, frames={"target": tgt}), ctx)
    assert result.df.count() == 0, "Email-only change must be suppressed when excluded via scd_context"


# ── Test 9: NULL vs "None" produce different hashes ─────────────────────────

def test_null_and_string_none_produce_different_hashes(spark):
    null_src   = spark.createDataFrame([("1", None,   "x@x.com")], _SRC_SCHEMA)
    string_src = spark.createDataFrame([("1", "None", "x@x.com")], _SRC_SCHEMA)
    t = ChangeDetectorTransformer()
    empty = _empty_target(spark)

    h_null   = t(PipelineState(df=null_src,   frames={"target": empty}), _ctx()).df.first()["scdHash"]
    h_string = t(PipelineState(df=string_src, frames={"target": empty}), _ctx()).df.first()["scdHash"]
    assert h_null != h_string


# ── Test 10: source_system_injected_from_global_ctx ───────────────────────────

def test_source_system_injected_from_global_ctx(spark):
    src = spark.createDataFrame([("1", "Alice", "a@x.com")], _SRC_SCHEMA)
    result = ChangeDetectorTransformer()(
        PipelineState(df=src, frames={"target": _empty_target(spark)}), _ctx()
    )
    assert result.df.first()["scdSourceSystem"] == "CRM"


_SRC_WITH_SS = StructType([
    StructField("id", StringType(), False),
    StructField("name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("scdSourceSystem", StringType(), True),
])

def test_source_system_preserved_from_source_column(spark):
    src = spark.createDataFrame([("1", "Alice", "a@x.com", "ERP")], _SRC_WITH_SS)
    result = ChangeDetectorTransformer()(
        PipelineState(df=src, frames={"target": _empty_target(spark)}),
        _ctx(source_system_from_source=True),
    )
    assert result.df.first()["scdSourceSystem"] == "ERP"


# ── Test 11: Uniqueness on (bk, scdVersion, scdSourceSystem) ─────────────────

@pytest.mark.parametrize("scenario,scd_type,load_type,src_data,make_tgt", [
    (
        "first_load", "scd2", "Full",
        [("1", "Alice", "a@x.com"), ("2", "Bob", "b@x.com")],
        lambda spark: None,
    ),
    (
        "scd2_change", "scd2", "Incremental",
        [("1", "Alice Updated", "a@x.com")],
        lambda spark: _target_row(spark, "1", "Alice", "a@x.com", 999, 3),
    ),
    (
        "scd1_change", "scd1", "Incremental",
        [("1", "Alice Updated", "a@x.com")],
        lambda spark: _target_row(spark, "1", "Alice", "a@x.com", 999, 1),
    ),
])
def test_candidates_unique_on_bk_version_ss(spark, scenario, scd_type, load_type, src_data, make_tgt):
    src = spark.createDataFrame(src_data, _SRC_SCHEMA)
    tgt = make_tgt(spark)
    if tgt is None:
        tgt = _empty_target(spark)
    state = PipelineState(df=src, frames={"target": tgt})
    result = ChangeDetectorTransformer()(state, _ctx(scd_type=scd_type, load_type=load_type))
    candidates = result.df
    total = candidates.count()
    distinct = candidates.select("id", "scdVersion", "scdSourceSystem").distinct().count()
    assert total == distinct, f"Duplicate candidates in scenario '{scenario}'"


# ── Test 12: Guard — inbound scdHash raises ValueError ───────────────────────

def test_raises_when_staged_df_contains_scd_hash(spark):
    schema = StructType([
        StructField("id", StringType(), False),
        StructField("scdHash", LongType(), True),
    ])
    src = spark.createDataFrame([("1", 12345)], schema)
    state = PipelineState(df=src, frames={"target": _empty_target(spark)})
    with pytest.raises(ValueError, match="scdHash"):
        ChangeDetectorTransformer()(state, _ctx())


# ── Test 13: scdRowKey generation ────────────────────────────────────────────

def test_new_row_has_not_deleted_flag(spark):
    src = spark.createDataFrame([("1", "Alice", "a@x.com")], _SRC_SCHEMA)
    result = ChangeDetectorTransformer()(
        PipelineState(df=src, frames={"target": _empty_target(spark)}), _ctx()
    )
    assert result.df.first()["scdDeletedFlag"] == "N"


def test_changed_row_has_not_deleted_flag(spark):
    src = spark.createDataFrame([("1", "Alice Updated", "a@x.com")], _SRC_SCHEMA)
    tgt = _target_row(spark, "1", "Alice", "a@x.com", hash_val=999, version=1)
    result = ChangeDetectorTransformer()(
        PipelineState(df=src, frames={"target": tgt}), _ctx()
    )
    assert result.df.first()["scdDeletedFlag"] == "N"


def test_row_key_is_deterministic(spark):
    src = spark.createDataFrame([("1", "Alice", "a@x.com")], _SRC_SCHEMA)
    t = ChangeDetectorTransformer()
    r1 = t(PipelineState(df=src, frames={"target": _empty_target(spark)}), _ctx()).df.first()["scdRowKey"]
    r2 = t(PipelineState(df=src, frames={"target": _empty_target(spark)}), _ctx()).df.first()["scdRowKey"]
    assert r1 == r2
    assert r1 is not None


def test_row_key_default_is_raw_bk(spark):
    """hash_row_key defaults to False: scdRowKey == str(business_key)."""
    src = spark.createDataFrame([("BK-42", "Alice", "a@x.com")], _SRC_SCHEMA)
    row = ChangeDetectorTransformer()(
        PipelineState(df=src, frames={"target": _empty_target(spark)}), _ctx()
    ).df.first()
    assert row["scdRowKey"] == "BK-42"


def test_row_key_sha256_when_hash_row_key_true(spark):
    """hash_row_key=True: scdRowKey is 64-char hex SHA-256 of the BK string."""
    src = spark.createDataFrame([("BK-42", "Alice", "a@x.com")], _SRC_SCHEMA)
    ctx = LoadContext(
        global_ctx=GlobalContext({
            "entity_name": "Customer", "source_system": "CRM",
            "target_table_path": "/tmp/t", "staging_table_path": "/tmp/s",
            "catalog": "test_catalog",
        }),
        staging_ctx=StagingContext({}),
        scd_ctx=SCDContext({"business_key_column": "id", "scd_type": "scd2", "scd_row_hashing": True}),
        runtime_ctx=RuntimeContext({"correlation_id": "c", "pipeline_name": "p", "application_name": "a", "serverless": True}),
        logging_ctx=LoggingContext({}),
    )
    row = ChangeDetectorTransformer()(
        PipelineState(df=src, frames={"target": _empty_target(spark)}), ctx
    ).df.first()
    assert len(row["scdRowKey"]) == 64
    assert row["scdRowKey"] != "BK-42"


# ── Test 14: Audit columns must not appear in deleted candidates ──────────────

def test_deleted_candidates_do_not_contain_audit_columns(spark):
    """Audit columns from Silver target must not appear in candidates output."""
    # Source has key "2" only; target has key "1" → key "1" absent from source → deleted candidate.
    src = spark.createDataFrame([("2", "Bob", "b@x.com")], _SRC_SCHEMA)
    tgt = _target_row(spark, "1", "Alice", "a@x.com", hash_val=123, version=2)
    state = PipelineState(df=src, frames={"target": tgt})

    result = ChangeDetectorTransformer()(state, _ctx(load_type="Full"))
    cols = set(result.df.columns)
    audit_cols = {"scdEffectiveFrom", "scdEffectiveTo", "scdCurrentFlag", "scdCorrelationId"}
    assert cols.isdisjoint(audit_cols), f"Audit columns leaked into candidates: {cols & audit_cols}"


# ── Test 15: Custom row_key_column from ColumnNamingPolicy ──────────────────────

def test_custom_row_key_column_name(spark):
    """Custom row_key_column from policy appears in candidates output."""
    from spark_quick_start.orchestration.column_policy import ColumnNamingPolicy
    from spark_quick_start.orchestration.models import SCDContext

    policy = ColumnNamingPolicy(
        row_key_column="natKey",
        hash_column="natHash",
        version_column="natVersion",
        effective_from_column="scdEffectiveFrom",
        effective_to_column="scdEffectiveTo",
        current_flag_column="scdCurrentFlag",
        deleted_flag_column="scdDeletedFlag",
        source_system_column="scdSourceSystem",
        correlation_id_column="scdCorrelationId",
    )
    scd_ctx = SCDContext({"business_key_column": "id"}, policy=policy)
    ctx = LoadContext(
        global_ctx=GlobalContext({
            "entity_name": "Customer", "source_system": "CRM",
            "target_table_path": "/tmp/t", "staging_table_path": "/tmp/s",
            "catalog": "test_catalog",
        }),
        staging_ctx=StagingContext({}),
        scd_ctx=scd_ctx,
        runtime_ctx=RuntimeContext({
            "correlation_id": "corr-1", "pipeline_name": "p", "application_name": "a",
            "serverless": True,
        }),
        logging_ctx=LoggingContext({}),
    )

    src_df = spark.createDataFrame([{"id": "A", "val": 1}], "id STRING, val INT")
    state = PipelineState(df=src_df, frames={"target": _empty_target(spark)})
    t = ChangeDetectorTransformer()
    result = t(state, ctx)

    assert "natKey" in result.df.columns
    assert "natHash" in result.df.columns
    assert "natVersion" in result.df.columns
    assert "scdRowKey" not in result.df.columns
    assert "scdHash" not in result.df.columns


# ── Test 16: Guard — required source columns must be present ─────────────────

def test_missing_business_key_column_raises(spark):
    """Clear error when the business key column is absent from the staged DataFrame."""
    ctx = _ctx()  # default: business_key_column="id"
    src_df = spark.createDataFrame([{"not_id": "A", "val": 1}])  # "id" is absent
    state = PipelineState(df=src_df, frames={})
    t = ChangeDetectorTransformer()
    with pytest.raises(ValueError, match="required source column.*missing.*id"):
        t(state, ctx)


def test_missing_source_deleted_flag_column_raises(spark):
    """Clear error when source_deleted_flag_column is configured but absent."""
    scd_ctx = SCDContext({
        "business_key_column": "id",
        "source_deleted_flag_column": "is_deleted",
    })
    ctx = LoadContext(
        global_ctx=GlobalContext({
            "entity_name": "Customer", "source_system": "CRM",
            "target_table_path": "/tmp/t", "staging_table_path": "/tmp/s",
            "catalog": "test_catalog",
        }),
        staging_ctx=StagingContext({}),
        scd_ctx=scd_ctx,
        runtime_ctx=RuntimeContext({
            "correlation_id": "corr-1", "pipeline_name": "p", "application_name": "a",
            "serverless": True,
        }),
        logging_ctx=LoggingContext({}),
    )
    src_df = spark.createDataFrame([{"id": "A", "val": 1}])  # "is_deleted" absent
    state = PipelineState(df=src_df, frames={})
    t = ChangeDetectorTransformer()
    with pytest.raises(ValueError, match="required source column.*missing.*is_deleted"):
        t(state, ctx)


def test_missing_both_required_columns_listed_in_one_error(spark):
    """Both missing columns appear in the single raised ValueError."""
    scd_ctx = SCDContext({
        "business_key_column": "id",
        "source_deleted_flag_column": "is_deleted",
    })
    ctx = LoadContext(
        global_ctx=GlobalContext({
            "entity_name": "Customer", "source_system": "CRM",
            "target_table_path": "/tmp/t", "staging_table_path": "/tmp/s",
            "catalog": "test_catalog",
        }),
        staging_ctx=StagingContext({}),
        scd_ctx=scd_ctx,
        runtime_ctx=RuntimeContext({
            "correlation_id": "corr-1", "pipeline_name": "p", "application_name": "a",
            "serverless": True,
        }),
        logging_ctx=LoggingContext({}),
    )
    src_df = spark.createDataFrame([{"val": 1}])  # neither "id" nor "is_deleted"
    state = PipelineState(df=src_df, frames={})
    t = ChangeDetectorTransformer()
    with pytest.raises(ValueError) as exc:
        t(state, ctx)
    msg = str(exc.value)
    assert "id" in msg
    assert "is_deleted" in msg


def test_source_deleted_flag_column_none_does_not_raise_when_column_absent(spark):
    """When source_deleted_flag_column is None (default), no error is raised even if
    a 'source_deleted_flag_column' value is absent from the DataFrame."""
    ctx = _ctx()  # source_deleted_flag_column defaults to None
    src_df = spark.createDataFrame([{"id": "A", "val": 1}])
    state = PipelineState(df=src_df, frames={})
    t = ChangeDetectorTransformer()
    t._spark = spark
    # Should not raise — None means "not configured"
    result = t(state, ctx)
    assert result is not None


# ── Helper for scd_ctx-parameterised tests ────────────────────────────────────

def _make_ctx(scd_ctx: SCDContext) -> LoadContext:
    return LoadContext(
        global_ctx=GlobalContext({
            "entity_name": "Customer", "source_system": "SYS",
            "target_table_path": "/tmp/t", "staging_table_path": "/tmp/s",
            "catalog": "test_catalog",
        }),
        staging_ctx=StagingContext({}),
        scd_ctx=scd_ctx,
        runtime_ctx=RuntimeContext({
            "correlation_id": "corr-1", "pipeline_name": "p", "application_name": "a",
            "serverless": True,
        }),
        logging_ctx=LoggingContext({}),
    )


# ── Test 17: Source-deleted row classified as deleted on incremental load ──────

def test_source_deleted_row_classified_as_deleted_incremental(spark):
    """Source row with deleted_flag_value is classified as 'deleted' on Incremental load."""
    scd_ctx = SCDContext({
        "business_key_column": "id",
        "source_deleted_flag_column": "is_deleted",
        "load_type": "Incremental",
        "scd_type": "scd2",
    })
    ctx = _make_ctx(scd_ctx=scd_ctx)

    tgt_df = spark.createDataFrame([{
        "id": "A", "val": 1,
        "scdHash": 12345, "scdVersion": 1, "scdRowKey": "rk_A",
        "scdSourceSystem": "SYS", "scdDeletedFlag": "N",
    }])
    src_df = spark.createDataFrame([{"id": "A", "val": 1, "is_deleted": "Y"}])
    state = PipelineState(df=src_df, frames={"target": tgt_df})

    t = ChangeDetectorTransformer()
    t._spark = spark
    result = t(state, ctx)

    rows = result.df.collect()
    assert len(rows) == 1
    assert rows[0]["_change_type"] == "deleted"
    assert rows[0]["scdDeletedFlag"] == "Y"
    assert rows[0]["_prev_scdVersion"] == 1  # must equal tgt scdVersion for merger to find the close-out row


# ── Test 18: Source-deleted row with no target is skipped ─────────────────────

def test_source_deleted_row_with_no_target_is_skipped(spark):
    """Source row marked deleted that has no matching target row is silently skipped."""
    scd_ctx = SCDContext({
        "business_key_column": "id",
        "source_deleted_flag_column": "is_deleted",
        "load_type": "Incremental",
    })
    ctx = _make_ctx(scd_ctx=scd_ctx)

    tgt_df = spark.createDataFrame([{
        "id": "B", "val": 2,
        "scdHash": 99999, "scdVersion": 1, "scdRowKey": "rk_B",
        "scdSourceSystem": "SYS", "scdDeletedFlag": "N",
    }])
    src_df = spark.createDataFrame([{"id": "A", "val": 1, "is_deleted": "Y"}])
    state = PipelineState(df=src_df, frames={"target": tgt_df})

    t = ChangeDetectorTransformer()
    t._spark = spark
    result = t(state, ctx)

    assert result.df.count() == 0


# ── Test 19: Source-deleted row excluded from new on first load ───────────────

def test_source_deleted_row_excluded_from_new_on_first_load(spark):
    """Source rows with deleted flag are not classified as 'new' on first load."""
    scd_ctx = SCDContext({
        "business_key_column": "id",
        "source_deleted_flag_column": "is_deleted",
    })
    ctx = _make_ctx(scd_ctx=scd_ctx)

    src_df = spark.createDataFrame([
        {"id": "A", "val": 1, "is_deleted": "N"},
        {"id": "B", "val": 2, "is_deleted": "Y"},
    ])
    state = PipelineState(df=src_df, frames={})

    t = ChangeDetectorTransformer()
    t._spark = spark
    result = t(state, ctx)

    rows = result.df.collect()
    assert len(rows) == 1
    assert rows[0]["id"] == "A"
    assert rows[0]["_change_type"] == "new"


# ── Test 20: Source-deleted flag excluded from hash ───────────────────────────

def test_source_deleted_flag_excluded_from_hash(spark):
    """is_deleted column value does not affect scdHash — only business columns are hashed."""
    scd_ctx = SCDContext({
        "business_key_column": "id",
        "source_deleted_flag_column": "is_deleted",
        "load_type": "Incremental",
    })
    ctx = _make_ctx(scd_ctx=scd_ctx)

    # Target row for "A" so both source variants go through the changed path
    tgt_df = spark.createDataFrame([{
        "id": "A", "val": 0,
        "scdHash": 99999, "scdVersion": 1, "scdRowKey": "rk_A",
        "scdSourceSystem": "SYS", "scdDeletedFlag": "N",
    }])

    # Two source rows: identical business values ("val": 1), differ only in is_deleted
    src_df1 = spark.createDataFrame([{"id": "A", "val": 1, "is_deleted": "N"}])
    src_df2 = spark.createDataFrame([{"id": "A", "val": 1, "is_deleted": "X"}])

    t = ChangeDetectorTransformer()
    t._spark = spark

    hash1 = t(PipelineState(df=src_df1, frames={"target": tgt_df}), ctx).df.collect()[0]["scdHash"]
    hash2 = t(PipelineState(df=src_df2, frames={"target": tgt_df}), ctx).df.collect()[0]["scdHash"]

    # Hashes must be equal — is_deleted is excluded from hash computation
    assert hash1 == hash2


# ── Test 21: Non-deleted source rows still classified normally ────────────────

def test_non_deleted_source_rows_still_classified_normally(spark):
    """Rows with is_deleted='N' are classified as changed as before."""
    scd_ctx = SCDContext({
        "business_key_column": "id",
        "source_deleted_flag_column": "is_deleted",
        "load_type": "Incremental",
        "scd_type": "scd2",
    })
    ctx = _make_ctx(scd_ctx=scd_ctx)

    tgt_df = spark.createDataFrame([{
        "id": "A", "val": 1,
        "scdHash": 99999, "scdVersion": 1, "scdRowKey": "rk_A",
        "scdSourceSystem": "SYS", "scdDeletedFlag": "N",
    }])
    src_df = spark.createDataFrame([{"id": "A", "val": 99, "is_deleted": "N"}])
    state = PipelineState(df=src_df, frames={"target": tgt_df})

    t = ChangeDetectorTransformer()
    t._spark = spark
    result = t(state, ctx)

    rows = result.df.collect()
    assert len(rows) == 1
    assert rows[0]["_change_type"] == "changed"


# ── Test 22: Source-deleted row classified as deleted on full load ──────────────

def test_source_deleted_row_classified_as_deleted_full_load(spark):
    """Source-deleted row on Full load is classified as 'deleted' (separate from key-absence deletes)."""
    scd_ctx = SCDContext({
        "business_key_column": "id",
        "source_deleted_flag_column": "is_deleted",
        "load_type": "Full",
        "scd_type": "scd2",
    })
    ctx = _make_ctx(scd_ctx=scd_ctx)

    tgt_df = spark.createDataFrame([
        {"id": "A", "val": 1, "scdHash": 111111, "scdVersion": 2, "scdRowKey": "rk_A",
         "scdSourceSystem": "SYS", "scdDeletedFlag": "N"},
        {"id": "B", "val": 2, "scdHash": 222222, "scdVersion": 1, "scdRowKey": "rk_B",
         "scdSourceSystem": "SYS", "scdDeletedFlag": "N"},
    ])
    # Source sends A as deleted, B is absent entirely (key-absence delete)
    src_df = spark.createDataFrame([{"id": "A", "val": 1, "is_deleted": "Y"}])
    state = PipelineState(df=src_df, frames={"target": tgt_df})

    t = ChangeDetectorTransformer()
    t._spark = spark
    result = t(state, ctx)

    rows = {r["id"]: r for r in result.df.collect()}
    # A: source-deleted → deleted
    assert rows["A"]["_change_type"] == "deleted"
    assert rows["A"]["scdDeletedFlag"] == "Y"
    assert rows["A"]["_prev_scdVersion"] == 2
    # B: key-absence delete → deleted
    assert rows["B"]["_change_type"] == "deleted"
    assert rows["B"]["scdDeletedFlag"] == "Y"


# ── Test 23: Output schema excludes source_deleted_flag_column ────────────────

def test_source_deleted_flag_column_not_in_output_schema(spark):
    """The control column (is_deleted) must not appear in the candidates output schema."""
    from spark_quick_start.orchestration.models import SCDContext
    scd_ctx = SCDContext({
        "business_key_column": "id",
        "source_deleted_flag_column": "is_deleted",
        "load_type": "Incremental",
    })
    ctx = _make_ctx(scd_ctx=scd_ctx)
    src_df = spark.createDataFrame([{"id": "A", "val": 1, "is_deleted": "N"}])
    state = PipelineState(df=src_df, frames={})
    t = ChangeDetectorTransformer()
    t._spark = spark
    result = t(state, ctx)
    assert "is_deleted" not in result.df.columns


# ── Test 24: SCD1 + source-deleted produces deleted with target version ───────

def test_source_deleted_row_scd1_produces_deleted_candidate(spark):
    """SCD1 + source_deleted_flag_column: deleted row emits one candidate with scdVersion from tgt."""
    from spark_quick_start.orchestration.models import SCDContext
    scd_ctx = SCDContext({
        "business_key_column": "id",
        "source_deleted_flag_column": "is_deleted",
        "load_type": "Incremental",
        "scd_type": "scd1",
    })
    ctx = _make_ctx(scd_ctx=scd_ctx)

    tgt_df = spark.createDataFrame([{
        "id": "A", "val": 1,
        "scdHash": "oldhash", "scdVersion": 3, "scdRowKey": "rk_A",
        "scdSourceSystem": "SYS", "scdDeletedFlag": "N",
    }])
    src_df = spark.createDataFrame([{"id": "A", "val": 1, "is_deleted": "Y"}])
    state = PipelineState(df=src_df, frames={"target": tgt_df})

    t = ChangeDetectorTransformer()
    t._spark = spark
    result = t(state, ctx)

    rows = result.df.collect()
    assert len(rows) == 1
    assert rows[0]["_change_type"] == "deleted"
    assert rows[0]["scdVersion"] == 3   # preserves tgt version for SCD1
    assert rows[0]["_prev_scdVersion"] == 3
    assert rows[0]["scdDeletedFlag"] == "Y"


# ── Test 25a: Multiple source-deleted keys in one batch ──────────────────────

def test_multiple_source_deleted_rows_all_classified_as_deleted(spark):
    """All rows flagged as deleted in a single batch are emitted as 'deleted' candidates."""
    scd_ctx = SCDContext({
        "business_key_column": "id",
        "source_deleted_flag_column": "is_deleted",
        "load_type": "Incremental",
        "scd_type": "scd2",
    })
    ctx = _make_ctx(scd_ctx=scd_ctx)

    tgt_df = spark.createDataFrame([
        {"id": "A", "val": 1, "scdHash": 111, "scdVersion": 1, "scdRowKey": "rk_A",
         "scdSourceSystem": "SYS", "scdDeletedFlag": "N"},
        {"id": "B", "val": 2, "scdHash": 222, "scdVersion": 3, "scdRowKey": "rk_B",
         "scdSourceSystem": "SYS", "scdDeletedFlag": "N"},
        {"id": "C", "val": 3, "scdHash": 333, "scdVersion": 2, "scdRowKey": "rk_C",
         "scdSourceSystem": "SYS", "scdDeletedFlag": "N"},
    ])
    src_df = spark.createDataFrame([
        {"id": "A", "val": 1, "is_deleted": "Y"},
        {"id": "B", "val": 2, "is_deleted": "Y"},
        {"id": "C", "val": 3, "is_deleted": "Y"},
    ])
    state = PipelineState(df=src_df, frames={"target": tgt_df})

    t = ChangeDetectorTransformer()
    t._spark = spark
    result = t(state, ctx)

    rows = {r["id"]: r for r in result.df.collect()}
    assert set(rows.keys()) == {"A", "B", "C"}
    for key in ("A", "B", "C"):
        assert rows[key]["_change_type"] == "deleted"
        assert rows[key]["scdDeletedFlag"] == "Y"
    # _prev_scdVersion must mirror each key's target version so the merger finds the right row to close out
    assert rows["A"]["_prev_scdVersion"] == 1
    assert rows["B"]["_prev_scdVersion"] == 3
    assert rows["C"]["_prev_scdVersion"] == 2


# ── Test 25b: Mixed batch — new, changed, and deleted in same source ───────────

def test_mixed_batch_new_changed_deleted_classified_correctly(spark):
    """A single source batch can contain new, changed, and source-deleted rows simultaneously."""
    scd_ctx = SCDContext({
        "business_key_column": "id",
        "source_deleted_flag_column": "is_deleted",
        "load_type": "Incremental",
        "scd_type": "scd2",
    })
    ctx = _make_ctx(scd_ctx=scd_ctx)

    # Target: A exists (will be changed), B exists (will be deleted). C does not exist (will be new).
    tgt_df = spark.createDataFrame([
        {"id": "A", "val": 10, "scdHash": 0, "scdVersion": 1, "scdRowKey": "rk_A",
         "scdSourceSystem": "SYS", "scdDeletedFlag": "N"},
        {"id": "B", "val": 20, "scdHash": 0, "scdVersion": 2, "scdRowKey": "rk_B",
         "scdSourceSystem": "SYS", "scdDeletedFlag": "N"},
    ])
    src_df = spark.createDataFrame([
        {"id": "A", "val": 99, "is_deleted": "N"},   # changed — different val
        {"id": "B", "val": 20, "is_deleted": "Y"},   # source-deleted — exists in target
        {"id": "C", "val": 30, "is_deleted": "N"},   # new — no target row
    ])
    state = PipelineState(df=src_df, frames={"target": tgt_df})

    t = ChangeDetectorTransformer()
    t._spark = spark
    result = t(state, ctx)

    rows = {r["id"]: r for r in result.df.collect()}
    assert set(rows.keys()) == {"A", "B", "C"}, f"Unexpected keys: {set(rows.keys())}"
    assert rows["A"]["_change_type"] == "changed"
    assert rows["B"]["_change_type"] == "deleted"
    assert rows["B"]["scdDeletedFlag"] == "Y"
    assert rows["B"]["_prev_scdVersion"] == 2
    assert rows["C"]["_change_type"] == "new"


# ── Test 25c: Custom deleted_flag_value (not 'Y') ─────────────────────────────

def test_custom_deleted_flag_value_respected(spark):
    """deleted_flag_value in SCDContext is used for comparison, not a hardcoded 'Y'."""
    scd_ctx = SCDContext({
        "business_key_column": "id",
        "source_deleted_flag_column": "status",
        "deleted_flag_value": "DELETED",
        "load_type": "Incremental",
        "scd_type": "scd2",
    })
    ctx = _make_ctx(scd_ctx=scd_ctx)

    tgt_df = spark.createDataFrame([{
        "id": "A", "val": 1, "scdHash": 999, "scdVersion": 1, "scdRowKey": "rk_A",
        "scdSourceSystem": "SYS", "scdDeletedFlag": "N",
    }])
    src_df = spark.createDataFrame([{"id": "A", "val": 1, "status": "DELETED"}])
    state = PipelineState(df=src_df, frames={"target": tgt_df})

    t = ChangeDetectorTransformer()
    t._spark = spark
    result = t(state, ctx)

    rows = result.df.collect()
    assert len(rows) == 1
    assert rows[0]["_change_type"] == "deleted"
    assert rows[0]["scdDeletedFlag"] == "Y"


# ── Test 25d: Resurrection — soft-deleted target reappears in source ──────────

def test_resurrected_record_detected_as_changed(spark):
    """A record previously soft-deleted (scdDeletedFlag='Y' in target) that reappears
    in source with the same business data must be classified as 'changed'.

    Without this, the record stays stuck with the deletion marker as its current
    version — the hash comparison alone cannot detect the resurrection because
    scdDeletedFlag is excluded from the hash to avoid spurious version bumps.
    """
    scd_ctx = SCDContext({
        "business_key_column": "id",
        "load_type": "Incremental",
        "scd_type": "scd2",
    })
    ctx = _make_ctx(scd_ctx=scd_ctx)

    # Target: 'A' is the current version but was previously soft-deleted
    tgt_df = spark.createDataFrame([{
        "id": "A", "val": 1,
        "scdHash": 0,           # placeholder — will be overwritten in test setup
        "scdVersion": 2, "scdRowKey": "rk_A",
        "scdSourceSystem": "SYS", "scdDeletedFlag": "Y",   # ← deletion marker
    }])

    # Compute the real hash so target and source match on business columns
    t = ChangeDetectorTransformer()
    t._spark = spark
    # Use a first-load run to get the canonical hash for id='A', val=1
    hash_state = t(
        PipelineState(df=spark.createDataFrame([{"id": "A", "val": 1}]), frames={}),
        ctx,
    )
    canonical_hash = hash_state.df.collect()[0]["scdHash"]

    # Build the real target with the correct hash
    tgt_df = spark.createDataFrame([{
        "id": "A", "val": 1,
        "scdHash": canonical_hash,
        "scdVersion": 2, "scdRowKey": "rk_A",
        "scdSourceSystem": "SYS", "scdDeletedFlag": "Y",
    }])
    # Source: same business data (same hash) — no deleted flag
    src_df = spark.createDataFrame([{"id": "A", "val": 1}])
    state = PipelineState(df=src_df, frames={"target": tgt_df})

    result = t(state, ctx)

    rows = result.df.collect()
    assert len(rows) == 1, f"Expected 1 candidate (resurrection), got {len(rows)}"
    assert rows[0]["_change_type"] == "changed", (
        f"Expected 'changed' for resurrected record, got '{rows[0]['_change_type']}'"
    )
    assert rows[0]["scdDeletedFlag"] == "N"
    assert rows[0]["scdVersion"] == 3   # tgt version (2) + 1


# ── Test 25: Empty source on Full load raises ValueError ──────────────────────

def test_full_load_empty_source_raises(spark):
    """Full load with an empty source DataFrame must raise ValueError to prevent mass deletion."""
    scd_ctx = SCDContext({"business_key_column": "id", "load_type": "Full"})
    ctx = _make_ctx(scd_ctx=scd_ctx)

    tgt_df = spark.createDataFrame([{
        "id": "A", "val": 1,
        "scdHash": "h1", "scdVersion": 1, "scdRowKey": "rk_A",
        "scdSourceSystem": "SYS", "scdDeletedFlag": "N",
    }])
    src_schema = spark.createDataFrame([{"id": "x", "val": 0}]).schema
    src_df = spark.createDataFrame([], src_schema)

    state = PipelineState(df=src_df, frames={"target": tgt_df})
    t = ChangeDetectorTransformer()
    t._spark = spark

    with pytest.raises(ValueError, match="Full load aborted"):
        t(state, ctx)
