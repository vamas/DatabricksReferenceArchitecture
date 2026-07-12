"""Tests for NativeSCDMergeTransformer and NativeSCDAppendTransformer."""
from __future__ import annotations

from datetime import datetime
from pathlib import Path
import sys
import types
from unittest.mock import MagicMock, patch

import pytest

# Ensure local src/ is importable in environments without editable installs.
repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

# Delta stub — load_pipeline.py imports DeltaTable at module level
if "delta" not in sys.modules:
    _d = types.ModuleType("delta")
    _dt = types.ModuleType("delta.tables")
    class _MockDeltaTable:
        @staticmethod
        def isDeltaTable(spark, path): return False
        @staticmethod
        def forPath(spark, path): return MagicMock()
    _dt.DeltaTable = _MockDeltaTable
    _d.tables = _dt
    sys.modules["delta"] = _d
    sys.modules["delta.tables"] = _dt

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from spark_quick_start.orchestration.transformers.native_scd import (
    NativeSCDMergeTransformer,
    NativeSCDAppendTransformer,
)
from spark_quick_start.orchestration.transformers.base import LoadContext, ProcessTransformer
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
        .appName("test_native_scd")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )


def _ctx(scd_type="scd2", load_type="Incremental"):
    return LoadContext(
        global_ctx=GlobalContext({
            "entity_name": "Customer", "source_system": "CRM",
            "target_table_path": "/tmp/t", "staging_table_path": "/tmp/s",
            "catalog": "test_catalog",
        }),
        staging_ctx=StagingContext({}),
        scd_ctx=SCDContext({"business_key_column": "id", "scd_type": scd_type, "load_type": load_type}),
        runtime_ctx=RuntimeContext({"correlation_id": "corr-1", "pipeline_name": "p", "application_name": "a"}),
        logging_ctx=LoggingContext({}),
    )


# Candidates schema — output of ChangeDetectorTransformer
_CAND_SCHEMA = StructType([
    StructField("id", StringType(), False),
    StructField("name", StringType(), True),
    StructField("scdHash", LongType(), True),
    StructField("scdVersion", LongType(), True),
    StructField("_prev_scdVersion", LongType(), True),
    StructField("scdRowKey", StringType(), True),
    StructField("scdDeletedFlag", StringType(), True),
    StructField("scdSourceSystem", StringType(), True),
    StructField("_change_type", StringType(), True),
])

_TGT_SCHEMA = StructType([
    StructField("id", StringType(), False),
    StructField("name", StringType(), True),
    StructField("scdHash", LongType(), True),
    StructField("scdVersion", LongType(), True),
    StructField("scdRowKey", StringType(), True),
    StructField("scdDeletedFlag", StringType(), True),
    StructField("scdSourceSystem", StringType(), True),
    StructField("scdCurrentFlag", StringType(), True),
    StructField("scdCorrelationId", StringType(), True),
    StructField("scdEffectiveFrom", TimestampType(), True),
    StructField("scdEffectiveTo", TimestampType(), True),
])

_T0 = datetime(2024, 1, 1)
_MAX_TS = datetime(2999, 12, 31, 23, 59, 59)


def _new_candidate(spark, id_val="1", name="Alice", version=1):
    return spark.createDataFrame(
        [(id_val, name, 12345, version, None, "rk", "N", "CRM", "new")],
        _CAND_SCHEMA,
    )


def _changed_candidate(spark, id_val="1", name="Alice Updated", new_version=2, prev_version=1):
    return spark.createDataFrame(
        [(id_val, name, 99999, new_version, prev_version, "rk", "N", "CRM", "changed")],
        _CAND_SCHEMA,
    )


def _deleted_candidate(spark, id_val="1", version=5):
    return spark.createDataFrame(
        [(id_val, "Alice", 12345, version, version, "rk", "Y", "CRM", "deleted")],
        _CAND_SCHEMA,
    )


def _tgt_row(spark, id_val="1", name="Alice", version=1):
    return spark.createDataFrame(
        [(id_val, name, 12345, version, "rk", "N", "CRM", "Y", "c0", _T0, _MAX_TS)],
        _TGT_SCHEMA,
    )


# ── Sanity ────────────────────────────────────────────────────────────────────

def test_native_scd_merge_is_process_transformer():
    assert issubclass(NativeSCDMergeTransformer, ProcessTransformer)


def test_native_scd_append_is_process_transformer():
    assert issubclass(NativeSCDAppendTransformer, ProcessTransformer)


# ── NativeSCDMergeTransformer ─────────────────────────────────────────────────

def _run_merge(spark, state, ctx):
    """Helper: run NativeSCDMergeTransformer with mocked helpers, capture staged view."""
    captured = {}

    def fake_merge(spark_s, scd_ctx, target_table, view_name, adapter, logger):
        captured["df"] = spark_s.table(view_name)
        return 0

    adapter = MagicMock()
    adapter.delta_table_exists.return_value = True

    t = NativeSCDMergeTransformer()
    t._spark = spark
    t._adapter = adapter
    t._logger = MagicMock()

    with patch("spark_quick_start.orchestration.transformers.native_scd.execute_scd_merge",
               side_effect=fake_merge), \
         patch("spark_quick_start.orchestration.transformers.native_scd.capture_merge_statistics",
               return_value=(1, 0, 0)), \
         patch("spark_quick_start.orchestration.transformers.native_scd.get_high_watermark",
               return_value="2024-01-01"):
        t(state, ctx)

    return captured.get("df"), t


def test_merge_new_row_has_audit_fields_stamped(spark):
    state = PipelineState(df=_new_candidate(spark), frames={"target": spark.createDataFrame([], _TGT_SCHEMA)})
    df, _ = _run_merge(spark, state, _ctx())
    row = df.first()
    assert row["scdEffectiveFrom"] is not None
    assert row["scdEffectiveTo"] is not None
    assert row["scdCurrentFlag"] == "Y"
    assert row["scdCorrelationId"] == "corr-1"


def test_merge_internal_cols_dropped_before_view(spark):
    state = PipelineState(df=_new_candidate(spark), frames={"target": spark.createDataFrame([], _TGT_SCHEMA)})
    df, _ = _run_merge(spark, state, _ctx())
    assert "_change_type" not in df.columns
    assert "_prev_scdVersion" not in df.columns


def test_merge_scd2_changed_produces_two_rows(spark):
    """Changed row yields new-version row + close-out row from target."""
    candidates = _changed_candidate(spark, new_version=2, prev_version=1)
    tgt = _tgt_row(spark, version=1)
    state = PipelineState(df=candidates, frames={"target": tgt})
    df, _ = _run_merge(spark, state, _ctx())

    assert df.count() == 2
    new_row   = df.filter(F.col("scdVersion") == 2).first()
    closeout  = df.filter(F.col("scdVersion") == 1).first()
    assert new_row["scdCurrentFlag"] == "Y"
    assert closeout["scdCurrentFlag"] == "N"
    assert closeout["scdEffectiveTo"] is not None


def test_merge_closeout_effective_to_before_new_effective_from(spark):
    """Close-out effective_to must be strictly earlier than new row effective_from."""
    candidates = _changed_candidate(spark, new_version=2, prev_version=1)
    tgt = _tgt_row(spark, version=1)
    state = PipelineState(df=candidates, frames={"target": tgt})
    df, _ = _run_merge(spark, state, _ctx())

    new_row  = df.filter(F.col("scdVersion") == 2).first()
    closeout = df.filter(F.col("scdVersion") == 1).first()
    assert closeout["scdEffectiveTo"] < new_row["scdEffectiveFrom"]


def test_merge_effective_from_is_consistent_within_call(spark):
    """All rows in a single __call__ must share the same scdEffectiveFrom value."""
    candidates = _changed_candidate(spark, new_version=2, prev_version=1)
    tgt = _tgt_row(spark, version=1)
    state = PipelineState(df=candidates, frames={"target": tgt})
    df, _ = _run_merge(spark, state, _ctx())

    from_values = {r["scdEffectiveFrom"] for r in df.collect() if r["scdCurrentFlag"] == "Y"}
    assert len(from_values) == 1, "All new-version rows must share the same effective_from"


def test_merge_sets_statistics_attributes(spark):
    state = PipelineState(df=_new_candidate(spark), frames={"target": spark.createDataFrame([], _TGT_SCHEMA)})
    _, t = _run_merge(spark, state, _ctx())
    assert hasattr(t, "inserted")
    assert hasattr(t, "updated")


# ── NativeSCDAppendTransformer ────────────────────────────────────────────────

def _run_append(spark, state, ctx):
    """Helper: run NativeSCDAppendTransformer with mocked helpers, capture staged view."""
    captured = {}

    def fake_append(spark_s, scd_ctx, target_table, view_name, adapter, logger):
        captured["df"] = spark_s.table(view_name)
        return 0

    adapter = MagicMock()
    adapter.delta_table_exists.return_value = True

    t = NativeSCDAppendTransformer()
    t._spark = spark
    t._adapter = adapter
    t._logger = MagicMock()

    with patch("spark_quick_start.orchestration.transformers.native_scd.execute_scd_append",
               side_effect=fake_append), \
         patch("spark_quick_start.orchestration.transformers.native_scd.capture_merge_statistics",
               return_value=(2, 0, 0)), \
         patch("spark_quick_start.orchestration.transformers.native_scd.get_high_watermark",
               return_value="2024-01-01"):
        t(state, ctx)

    return captured.get("df"), t


def test_append_excludes_deleted_candidates(spark):
    all_candidates = (
        _new_candidate(spark, id_val="1")
        .unionByName(_changed_candidate(spark, id_val="2"))
        .unionByName(_deleted_candidate(spark, id_val="3"))
    )
    state = PipelineState(df=all_candidates, frames={"target": spark.createDataFrame([], _TGT_SCHEMA)})
    df, _ = _run_append(spark, state, _ctx())

    assert df.count() == 2
    assert "_change_type" not in df.columns


def test_append_stamps_audit_fields(spark):
    state = PipelineState(df=_new_candidate(spark), frames={"target": spark.createDataFrame([], _TGT_SCHEMA)})
    df, _ = _run_append(spark, state, _ctx())
    row = df.first()
    assert row["scdEffectiveFrom"] is not None
    assert row["scdEffectiveTo"] is not None
    assert row["scdCurrentFlag"] == "Y"


def test_append_internal_cols_dropped(spark):
    state = PipelineState(df=_new_candidate(spark), frames={"target": spark.createDataFrame([], _TGT_SCHEMA)})
    df, _ = _run_append(spark, state, _ctx())
    assert "_change_type" not in df.columns
    assert "_prev_scdVersion" not in df.columns


# ── Delete close-out preserves original scdEffectiveFrom ─────────────────────

def test_merge_full_load_deleted_produces_closeout_and_new_version(spark):
    """A deleted candidate must produce 2 rows: close-out (N) of old version and new soft-delete version (Y)."""
    deleted = _deleted_candidate(spark, id_val="1", version=2)
    tgt = _tgt_row(spark, id_val="1", version=2)
    state = PipelineState(df=deleted, frames={"target": tgt})

    ctx = _ctx(scd_type="scd2", load_type="Full")
    df, _ = _run_merge(spark, state, ctx)

    assert df.count() == 2, f"Expected 2 rows (close-out + soft-delete insert), got {df.count()}"

    closed = df.filter(df["scdCurrentFlag"] == "N").first()
    assert closed is not None, "No close-out row (scdCurrentFlag=N)"
    assert closed["scdEffectiveFrom"] == _T0, f"Close-out must preserve original effective_from {_T0}"
    assert closed["scdVersion"] == 2

    new_ver = df.filter(df["scdCurrentFlag"] == "Y").first()
    assert new_ver is not None, "No soft-delete insert row (scdCurrentFlag=Y)"
    assert new_ver["scdVersion"] == 3, f"New deleted version must be old_version+1, got {new_ver['scdVersion']}"
    assert new_ver["scdDeletedFlag"] == "Y"


def test_merge_incremental_deleted_produces_closeout_and_new_version(spark):
    """Incremental deleted candidate must behave identically to Full-load deleted:
    close-out the existing current row (scdCurrentFlag=N) + insert new soft-delete version (Y).

    Previously Group C was gated on load_type='Full', leaving incremental deletes
    without a close-out — the old version would stay scdCurrentFlag='Y' forever.
    """
    deleted = _deleted_candidate(spark, id_val="1", version=2)
    tgt = _tgt_row(spark, id_val="1", version=2)
    state = PipelineState(df=deleted, frames={"target": tgt})

    ctx = _ctx(scd_type="scd2", load_type="Incremental")   # ← key difference from existing test
    df, _ = _run_merge(spark, state, ctx)

    assert df.count() == 2, f"Expected 2 rows (close-out + soft-delete insert), got {df.count()}"

    closed = df.filter(df["scdCurrentFlag"] == "N").first()
    assert closed is not None, "No close-out row (scdCurrentFlag=N)"
    assert closed["scdEffectiveFrom"] == _T0, "Close-out must preserve original scdEffectiveFrom"
    assert closed["scdVersion"] == 2

    new_ver = df.filter(df["scdCurrentFlag"] == "Y").first()
    assert new_ver is not None, "No soft-delete insert row (scdCurrentFlag=Y)"
    assert new_ver["scdVersion"] == 3, f"New deleted version must be prev+1, got {new_ver['scdVersion']}"
    assert new_ver["scdDeletedFlag"] == "Y"
