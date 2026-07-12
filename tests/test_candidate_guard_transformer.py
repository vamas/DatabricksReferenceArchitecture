"""Tests for CandidateGuardTransformer."""
from __future__ import annotations

from pathlib import Path
import sys

import pytest
from pyspark.sql import SparkSession

# Ensure local src/ is importable in environments without editable installs.
repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

from spark_quick_start.orchestration.transformers.candidate_guard import CandidateGuardTransformer
from spark_quick_start.orchestration.transformers.base import LoadContext
from spark_quick_start.orchestration.transformers.state import PipelineState
from spark_quick_start.orchestration.models import (
    GlobalContext, LoggingContext, RuntimeContext, SCDContext, StagingContext,
)


@pytest.fixture(scope="session")
def spark():
    # DBX/Serverless uses Spark Connect and provides an active session.
    # Setting .master("local[1]") in that environment raises:
    # CANNOT_CONFIGURE_SPARK_CONNECT_MASTER.
    active = SparkSession.getActiveSession()
    if active is not None:
        return active

    # Local/CI fallback (no active session) — create a tiny local Spark session.
    return (
        SparkSession.builder
        .master("local[1]")
        .appName("test_candidate_guard")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )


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
            "correlation_id": "c",
            "pipeline_name": "p",
            "application_name": "a",
            # Keep tests portable across local Spark and DBX serverless (Spark Connect),
            # where DataFrame.cache()/persist() is not supported.
            "serverless": True,
        }),
        logging_ctx=LoggingContext({}),
    )


def _ctx():
    return _make_ctx(SCDContext({"business_key_column": "id", "scd_type": "scd2"}))


# ── unique keys pass through ──────────────────────────────────────────────────

def test_unique_keys_returns_state_unchanged(spark):
    df = spark.createDataFrame([
        {"id": "A", "scdSourceSystem": "SYS", "_change_type": "new"},
        {"id": "B", "scdSourceSystem": "SYS", "_change_type": "changed"},
        {"id": "C", "scdSourceSystem": "SYS", "_change_type": "deleted"},
    ])
    state = PipelineState(df=df, frames={})
    t = CandidateGuardTransformer()
    result = t(state, _ctx())
    assert result is state


def test_empty_candidates_halts_pipeline(spark):
    df = spark.createDataFrame([], "id string, scdSourceSystem string, _change_type string")
    state = PipelineState(df=df, frames={})
    result = CandidateGuardTransformer()(state, _ctx())
    assert result.halted is True
    assert result.halt_reason != ""


def test_single_row_passes(spark):
    df = spark.createDataFrame([{"id": "A", "scdSourceSystem": "SYS", "_change_type": "new"}])
    state = PipelineState(df=df, frames={})
    result = CandidateGuardTransformer()(state, _ctx())
    assert result is state


# ── duplicate keys raise ValueError ──────────────────────────────────────────

def test_duplicate_key_raises(spark):
    df = spark.createDataFrame([
        {"id": "A", "scdSourceSystem": "SYS", "_change_type": "changed"},
        {"id": "A", "scdSourceSystem": "SYS", "_change_type": "deleted"},
    ])
    state = PipelineState(df=df, frames={})
    with pytest.raises(ValueError, match="more than one candidate"):
        CandidateGuardTransformer()(state, _ctx())


def test_error_message_contains_offending_key(spark):
    df = spark.createDataFrame([
        {"id": "DUPE_KEY", "scdSourceSystem": "SYS", "_change_type": "changed"},
        {"id": "DUPE_KEY", "scdSourceSystem": "SYS", "_change_type": "deleted"},
    ])
    state = PipelineState(df=df, frames={})
    with pytest.raises(ValueError, match="DUPE_KEY"):
        CandidateGuardTransformer()(state, _ctx())


def test_error_message_contains_both_change_types(spark):
    df = spark.createDataFrame([
        {"id": "A", "scdSourceSystem": "SYS", "_change_type": "changed"},
        {"id": "A", "scdSourceSystem": "SYS", "_change_type": "deleted"},
    ])
    state = PipelineState(df=df, frames={})
    with pytest.raises(ValueError) as exc_info:
        CandidateGuardTransformer()(state, _ctx())
    msg = str(exc_info.value)
    assert "changed" in msg
    assert "deleted" in msg


def test_only_duplicate_key_flagged_not_unique_ones(spark):
    df = spark.createDataFrame([
        {"id": "A", "scdSourceSystem": "SYS", "_change_type": "changed"},
        {"id": "A", "scdSourceSystem": "SYS", "_change_type": "deleted"},
        {"id": "B", "scdSourceSystem": "SYS", "_change_type": "new"},   # unique — should not appear in error
    ])
    state = PipelineState(df=df, frames={})
    with pytest.raises(ValueError) as exc_info:
        CandidateGuardTransformer()(state, _ctx())
    msg = str(exc_info.value)
    assert "'A'" in msg
    assert "'B'" not in msg


def test_multiple_duplicate_keys_all_reported(spark):
    df = spark.createDataFrame([
        {"id": "A", "scdSourceSystem": "SYS", "_change_type": "changed"},
        {"id": "A", "scdSourceSystem": "SYS", "_change_type": "deleted"},
        {"id": "B", "scdSourceSystem": "SYS", "_change_type": "new"},
        {"id": "B", "scdSourceSystem": "SYS", "_change_type": "changed"},
    ])
    state = PipelineState(df=df, frames={})
    with pytest.raises(ValueError) as exc_info:
        CandidateGuardTransformer()(state, _ctx())
    msg = str(exc_info.value)
    assert "'A'" in msg
    assert "'B'" in msg


# ── same key, different source systems — not a duplicate ─────────────────────

def test_same_key_different_source_system_is_not_a_duplicate(spark):
    df = spark.createDataFrame([
        {"id": "A", "scdSourceSystem": "SYS1", "_change_type": "new"},
        {"id": "A", "scdSourceSystem": "SYS2", "_change_type": "new"},
    ])
    state = PipelineState(df=df, frames={})
    result = CandidateGuardTransformer()(state, _ctx())
    assert result is state
