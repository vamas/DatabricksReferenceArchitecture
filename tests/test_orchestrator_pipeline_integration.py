"""
Tests for WI-06: transformer pipeline wired into LoadOrchestrator.run().

These tests verify the branching logic in run() without a live Spark session.
"""
from __future__ import annotations

from pathlib import Path
import sys
import pytest
from unittest.mock import MagicMock, patch

# Ensure local src/ is importable in environments without editable installs.
repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

from spark_quick_start.orchestration.orchestrator import LoadOrchestrator
from spark_quick_start.orchestration.transformers.base import SourceTransformer, ProcessTransformer, LoadContext
from spark_quick_start.orchestration.transformers.native_scd import NativeSCDMergeTransformer
from spark_quick_start.orchestration.transformers.state import PipelineState


def _make_orchestrator() -> LoadOrchestrator:
    """Build a bare LoadOrchestrator bypassing __init__."""
    orch = LoadOrchestrator.__new__(LoadOrchestrator)
    orch._spark = MagicMock()
    orch._adapter = MagicMock()
    orch._load_context_json = "{}"
    orch._data_storage_path = ""
    orch._data_eng_path = ""
    orch._injected_logger = MagicMock()
    orch._injected_logger.finalize.return_value = "{}"
    orch._transformers = []
    return orch


def _make_ctx() -> MagicMock:
    ctx = MagicMock()
    ctx.runtime_ctx.correlation_id = "corr-1"
    ctx.global_ctx.entity_name = "TestEntity"
    ctx.logging_ctx = MagicMock()
    ctx.global_ctx.staging_ctx = MagicMock()
    ctx.global_ctx.scd_ctx = MagicMock()
    ctx.global_ctx.runtime_ctx = MagicMock()
    ctx.global_ctx.logging_ctx = MagicMock()
    ctx.staging_ctx = MagicMock()
    ctx.scd_ctx = MagicMock()
    return ctx


def test_run_uses_pipeline_when_transformers_registered():
    orch = _make_orchestrator()
    mock_source = MagicMock(spec=SourceTransformer)
    orch._transformers = [mock_source]

    fake_ctx = _make_ctx()
    mock_df = MagicMock()

    with (
        patch.object(LoadOrchestrator, '_run_pipeline', return_value=mock_df) as mock_pipeline,
        patch('spark_quick_start.orchestration.orchestrator.LoadContextManager') as mock_cm,
        patch('spark_quick_start.orchestration.orchestrator.OrchestratorLogger'),
        patch('spark_quick_start.orchestration.load_pipeline.log_runtime'),
    ):
        mock_cm.return_value = fake_ctx
        fake_ctx.parse = MagicMock()
        fake_ctx.validate_all = MagicMock()

        orch.run()

    mock_pipeline.assert_called_once()


def test_run_returns_error_when_no_transformers():
    """run() with no transformers should return an error ExecutionResult."""
    orch = _make_orchestrator()
    orch._transformers = []

    fake_ctx = _make_ctx()

    with (
        patch('spark_quick_start.orchestration.orchestrator.LoadContextManager') as mock_cm,
        patch('spark_quick_start.orchestration.orchestrator.OrchestratorLogger'),
        patch('spark_quick_start.orchestration.load_pipeline.log_runtime'),
    ):
        mock_cm.return_value = fake_ctx
        fake_ctx.parse = MagicMock()
        fake_ctx.validate_all = MagicMock()

        result = orch.run()

    assert result.status == "error"
    assert "transformers" in result.error_details.get("error_message", "").lower()


def test_run_pipeline_harvests_scd_metrics():
    orch = _make_orchestrator()

    scd_tx = NativeSCDMergeTransformer()
    scd_tx.inserted = 5
    scd_tx.updated = 3
    scd_tx.hwm_before = "2024-01"
    scd_tx.hwm_after = "2024-02"
    scd_tx.hwm_column = "scdEffectiveFrom"
    orch._transformers = [MagicMock(spec=SourceTransformer), scd_tx]

    fake_ctx = _make_ctx()
    fake_state = PipelineState(df=MagicMock())

    with (
        patch.object(LoadOrchestrator, '_run_pipeline', return_value=fake_state),
        patch('spark_quick_start.orchestration.orchestrator.LoadContextManager') as mock_cm,
        patch('spark_quick_start.orchestration.orchestrator.OrchestratorLogger'),
        patch('spark_quick_start.orchestration.load_pipeline.log_runtime'),
    ):
        mock_cm.return_value = fake_ctx
        fake_ctx.parse = MagicMock()
        fake_ctx.validate_all = MagicMock()

        result = orch.run()

    assert result.metrics['inserted_count'] == 5
    assert result.metrics['updated_count'] == 3
    assert result.metrics['hwm_value_before'] == "2024-01"
    assert result.metrics['hwm_value_after'] == "2024-02"


# ── _run_pipeline unit tests ─────────────────────────────────────────────────

def _make_load_ctx() -> MagicMock:
    """Build a minimal LoadContextManager mock for _run_pipeline."""
    ctx = MagicMock()
    ctx.global_ctx = MagicMock()
    ctx.staging_ctx = MagicMock()
    ctx.scd_ctx = MagicMock()
    ctx.runtime_ctx = MagicMock()
    ctx.logging_ctx = MagicMock()
    return ctx


def test_run_pipeline_returns_pipeline_state():
    """_run_pipeline should return a PipelineState, not a raw DataFrame."""
    orch = _make_orchestrator()

    fake_df = MagicMock()
    expected_state = PipelineState(df=fake_df)

    source = MagicMock(spec=SourceTransformer)
    source.produce.return_value = expected_state
    orch._transformers = [source]

    ctx = _make_load_ctx()
    logger = MagicMock()

    result = orch._run_pipeline(ctx, logger)

    assert isinstance(result, PipelineState)
    assert result is expected_state


def test_run_pipeline_plain_callable_shim():
    """A plain (df, ctx) -> df callable should be accepted and shimmed via with_df()."""
    orch = _make_orchestrator()

    fake_df = MagicMock()
    transformed_df = MagicMock()
    initial_state = PipelineState(df=fake_df)

    source = MagicMock(spec=SourceTransformer)
    source.produce.return_value = initial_state

    shim_callable = MagicMock(return_value=transformed_df)

    orch._transformers = [source, shim_callable]

    ctx = _make_load_ctx()
    logger = MagicMock()

    result = orch._run_pipeline(ctx, logger)

    shim_callable.assert_called_once()
    call_args = shim_callable.call_args
    assert call_args[0][0] is fake_df  # first arg is the raw df
    assert isinstance(result, PipelineState)
    assert result.df is transformed_df


def test_run_pipeline_process_transformer_called_with_state():
    """A ProcessTransformer should receive PipelineState, not a raw DataFrame."""
    orch = _make_orchestrator()

    fake_df = MagicMock()
    initial_state = PipelineState(df=fake_df)
    output_state = PipelineState(df=MagicMock())

    source = MagicMock(spec=SourceTransformer)
    source.produce.return_value = initial_state

    process = MagicMock(spec=ProcessTransformer)
    process.return_value = output_state

    orch._transformers = [source, process]

    ctx = _make_load_ctx()
    logger = MagicMock()

    result = orch._run_pipeline(ctx, logger)

    process.assert_called_once()
    call_args = process.call_args
    assert isinstance(call_args[0][0], PipelineState)
    assert result is output_state


def test_run_pipeline_raises_when_no_transformers():
    orch = _make_orchestrator()
    orch._transformers = []
    ctx = _make_load_ctx()
    with pytest.raises(ValueError, match="empty transformer list"):
        orch._run_pipeline(ctx, MagicMock())


def test_run_pipeline_raises_when_first_is_not_source():
    orch = _make_orchestrator()
    orch._transformers = [MagicMock(spec=ProcessTransformer)]
    ctx = _make_load_ctx()
    with pytest.raises(ValueError, match="SourceTransformer"):
        orch._run_pipeline(ctx, MagicMock())


def test_run_pipeline_raises_when_source_at_non_zero_position():
    orch = _make_orchestrator()
    orch._transformers = [MagicMock(spec=SourceTransformer), MagicMock(spec=SourceTransformer)]
    ctx = _make_load_ctx()
    with pytest.raises(ValueError):
        orch._run_pipeline(ctx, MagicMock())


def test_run_pipeline_raises_on_exploding_transformer():
    """A transformer that raises halts the pipeline with the original exception."""
    class _ExplodingProcess(ProcessTransformer):
        def _run(self, state, ctx):
            raise RuntimeError("kaboom")

    import json
    from spark_quick_start.orchestration.context_manager import LoadContextManager
    ctx = LoadContextManager(json.dumps({
        "global_context": {
            "entity_name": "E", "source_system": "S",
            "target_table_path": "/t", "staging_table_path": "/s",
        },
        "staging_context": {},
        "scd_context": {"business_key_column": "id", "effective_from_column": "ef", "scd_type": "scd1"},
        "runtime_context": {},
        "logging_context": {},
    }))
    ctx.parse("", "")

    source = MagicMock(spec=SourceTransformer)
    source.produce.return_value = PipelineState(df=MagicMock())

    orch = _make_orchestrator()
    orch._transformers = [source, _ExplodingProcess()]

    from spark_quick_start.logger import OrchestratorLogger
    with pytest.raises(RuntimeError, match="kaboom"):
        orch._run_pipeline(ctx, OrchestratorLogger())
