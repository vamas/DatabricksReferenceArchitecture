"""
Smoke tests for pipeline factory: default_pipeline() and append_pipeline().
"""
from __future__ import annotations

from pathlib import Path
import sys
from unittest.mock import MagicMock, patch

# Ensure local src/ is importable in environments without editable installs.
repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

from spark_quick_start.orchestration import default_pipeline, append_pipeline
from spark_quick_start.orchestration.orchestrator import LoadOrchestrator
from spark_quick_start.orchestration.transformers import (
    StagingTransformer,
    TargetTableTransformer,
    ChangeDetectorTransformer,
    NativeSCDMergeTransformer,
    NativeSCDAppendTransformer,
)


def _mock_spark():
    return MagicMock()


def _mock_adapter():
    return MagicMock()


def test_default_pipeline_returns_orchestrator():
    with patch('spark_quick_start.orchestration.orchestrator.LoadOrchestrator._resolve_adapter'):
        orch = default_pipeline("{}", _mock_spark(), adapter=_mock_adapter())
    assert isinstance(orch, LoadOrchestrator)


def test_default_pipeline_registers_4_step_merge_chain():
    with patch('spark_quick_start.orchestration.orchestrator.LoadOrchestrator._resolve_adapter'):
        orch = default_pipeline("{}", _mock_spark(), adapter=_mock_adapter())
    assert len(orch._transformers) == 4
    assert isinstance(orch._transformers[0], StagingTransformer)
    assert isinstance(orch._transformers[1], TargetTableTransformer)
    assert isinstance(orch._transformers[2], ChangeDetectorTransformer)
    assert isinstance(orch._transformers[3], NativeSCDMergeTransformer)


def test_append_pipeline_registers_4_step_append_chain():
    with patch('spark_quick_start.orchestration.orchestrator.LoadOrchestrator._resolve_adapter'):
        orch = append_pipeline("{}", _mock_spark(), adapter=_mock_adapter())
    assert len(orch._transformers) == 4
    assert isinstance(orch._transformers[0], StagingTransformer)
    assert isinstance(orch._transformers[1], TargetTableTransformer)
    assert isinstance(orch._transformers[2], ChangeDetectorTransformer)
    assert isinstance(orch._transformers[3], NativeSCDAppendTransformer)


def test_default_pipeline_supports_fluent_add():
    """Additional transformer can be chained after the factory call."""
    custom = MagicMock()
    with patch('spark_quick_start.orchestration.orchestrator.LoadOrchestrator._resolve_adapter'):
        orch = default_pipeline("{}", _mock_spark(), adapter=_mock_adapter()).add(custom)
    assert len(orch._transformers) == 5
    assert orch._transformers[4] is custom


def test_default_pipeline_import_from_orchestration_package():
    """Verify the factory is importable from the top-level package."""
    from spark_quick_start.orchestration import default_pipeline as dp, append_pipeline as ap
    assert callable(dp)
    assert callable(ap)


def test_new_transformers_importable_from_orchestration_package():
    """Core transformers are top-level exports from orchestration package."""
    from spark_quick_start.orchestration import (
        TargetTableTransformer, ChangeDetectorTransformer, PipelineState,
        NativeSCDMergeTransformer, NativeSCDAppendTransformer,
    )
    assert TargetTableTransformer is not None
    assert ChangeDetectorTransformer is not None
    assert NativeSCDMergeTransformer is not None
    assert NativeSCDAppendTransformer is not None
    assert PipelineState is not None
