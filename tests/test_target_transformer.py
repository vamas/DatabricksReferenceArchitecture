from __future__ import annotations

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

# Stub delta so import succeeds without a real Spark session
if "delta" not in sys.modules:
    _d = types.ModuleType("delta")
    _dt = types.ModuleType("delta.tables")
    class _MockDeltaTable:
        @staticmethod
        def isDeltaTable(s, p): return False
        @staticmethod
        def forPath(s, p): return MagicMock()
    _dt.DeltaTable = _MockDeltaTable
    _d.tables = _dt
    sys.modules["delta"] = _d
    sys.modules["delta.tables"] = _dt

from spark_quick_start.orchestration.transformers.target import TargetTableTransformer
from spark_quick_start.orchestration.transformers.base import LoadContext, ProcessTransformer
from spark_quick_start.orchestration.transformers.state import PipelineState
from spark_quick_start.orchestration.models import (
    GlobalContext, StagingContext, SCDContext, RuntimeContext, LoggingContext,
)


def _ctx():
    return LoadContext(
        global_ctx=GlobalContext({"entity_name": "E", "source_system": "S",
                                   "target_table_path": "/t", "staging_table_path": "/s",
                                   "catalog": "test_catalog"}),
        staging_ctx=StagingContext({}),
        scd_ctx=SCDContext({"business_key_column": "id"}),
        runtime_ctx=RuntimeContext({"correlation_id": "c1", "pipeline_name": "p", "application_name": "a"}),
        logging_ctx=LoggingContext({}),
    )


def _state():
    return PipelineState(df=MagicMock())


def test_target_table_transformer_is_process_transformer():
    assert issubclass(TargetTableTransformer, ProcessTransformer)


def test_target_table_transformer_stashes_target_df():
    spark = MagicMock()
    staged_df = MagicMock()
    target_df = MagicMock()

    with patch(
        "spark_quick_start.orchestration.transformers.target.load_target_dataframe",
        return_value=(MagicMock(), target_df),
    ):
        t = TargetTableTransformer()
        t._spark = spark
        t._adapter = MagicMock()
        state = PipelineState(df=staged_df)
        result = t(state, _ctx())

    assert result.frames["target"] is target_df


def test_target_table_transformer_preserves_primary_df():
    staged_df = MagicMock()

    with patch(
        "spark_quick_start.orchestration.transformers.target.load_target_dataframe",
        return_value=(MagicMock(), MagicMock()),
    ):
        t = TargetTableTransformer()
        t._spark = MagicMock()
        state = PipelineState(df=staged_df)
        result = t(state, _ctx())

    assert result.df is staged_df


def test_target_table_transformer_calls_load_target_dataframe():
    with patch(
        "spark_quick_start.orchestration.transformers.target.load_target_dataframe",
        return_value=(MagicMock(), MagicMock()),
    ) as mock_load:
        t = TargetTableTransformer()
        t._spark = MagicMock()
        t(PipelineState(df=MagicMock()), _ctx())

    mock_load.assert_called_once()


def test_target_table_transformer_stashes_none_on_first_load():
    """When target table doesn't exist load_target_dataframe returns (None, None).
    None is stashed in frames["target"] — prepare_merge_candidates handles it."""
    with patch(
        "spark_quick_start.orchestration.transformers.target.load_target_dataframe",
        return_value=(None, None),
    ):
        t = TargetTableTransformer()
        t._spark = MagicMock()
        result = t(PipelineState(df=MagicMock()), _ctx())

    assert "target" in result.frames
    assert result.frames["target"] is None
