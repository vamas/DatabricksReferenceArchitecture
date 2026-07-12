"""
Tests for staging_pipeline.py
==============================

Coverage:
  - execute_staging_phases (sequential, parallel, batched)
  - create_staging_main_function (success, error, correlation_id)
  - initialize_logging (basic fallback covered via create_staging_main_function)

No live Delta or cloud workspace required.  Uses MockPlatformAdapter and
NotebookExecutor to drive all orchestration paths in-process.
"""
from __future__ import annotations

import json
import logging
from dataclasses import asdict
from pathlib import Path
import sys
from unittest.mock import MagicMock, patch

import pytest

# Ensure local src/ is importable in environments without editable installs.
repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

from spark_quick_start.adapters.platform_adapter import MockPlatformAdapter
from spark_quick_start.orchestration.context_manager import LoadContextManager
from spark_quick_start.orchestration.models import ExecutionMetrics, ExecutionResult
from spark_quick_start.orchestration.notebook_executor import NotebookExecutor
from spark_quick_start.orchestration.staging_pipeline import (
    _resolve_notebook_name,
    create_staging_main_function,
    execute_staging_phases,
    initialize_logging,
)


# ============================================================================
# HELPERS
# ============================================================================

def _null_logger() -> logging.Logger:
    logger = logging.getLogger("test_staging_pipeline_null")
    if not logger.handlers:
        logger.addHandler(logging.NullHandler())
    return logger


def _make_ctx(nb_names=None, parallel=0, max_parallel=None) -> LoadContextManager:
    """Build a minimal parsed LoadContextManager without a live SparkSession."""
    nb_names = nb_names or ["NB_A"]
    stages = [{"nb_name": n} for n in nb_names]
    data = json.dumps({
        "global_context": {
            "entity_name": "E",
            "source_system": "S",
            "target_table_path": "/t",
            "staging_table_path": "/s",
        },
        "staging_context": {"stages": stages},
        "scd_context": {"business_key_column": "id"},
        "runtime_context": {
            "correlation_id": "c",
            "pipeline_name": "P",
            "application_name": "A",
            "parallel_execution_enabled": parallel,
            **({"max_parallel_staging": max_parallel} if max_parallel else {}),
        },
        "logging_context": {
            "logging_level": "INFO",
            "log_file_name": "l",
            "log_file_dir": "/tmp",
        },
    })
    ctx = LoadContextManager(data)
    ctx.parse("", "")
    return ctx


# ============================================================================
# TestResolveNotebookName
# ============================================================================

class TestResolveNotebookName:
    def test_returns_adapter_name_when_non_empty(self):
        assert _resolve_notebook_name("MyNotebook", "/tmp/stage__MyNotebook") == "MyNotebook"

    def test_strips_whitespace_from_adapter_name(self):
        assert _resolve_notebook_name("  MyNotebook  ", "/tmp/stage__MyNotebook") == "MyNotebook"

    def test_falls_back_to_path_suffix_when_none(self):
        assert _resolve_notebook_name(None, "/tmp/stage__NB_Stage_Customer") == "NB_Stage_Customer"

    def test_falls_back_to_path_suffix_when_empty_string(self):
        assert _resolve_notebook_name("", "/tmp/stage__NB_Stage_Customer") == "NB_Stage_Customer"

    def test_falls_back_to_path_suffix_when_whitespace(self):
        assert _resolve_notebook_name("   ", "/tmp/stage__NB_Stage_Customer") == "NB_Stage_Customer"

    def test_returns_full_path_when_no_double_underscore(self):
        assert _resolve_notebook_name(None, "/tmp/stage") == "/tmp/stage"

    def test_uses_last_suffix_for_multiple_double_underscores(self):
        assert _resolve_notebook_name(None, "/tmp/base__prefix_NB_Stage") == "prefix_NB_Stage"

    def test_path_prefix_included_in_fallback_value(self):
        assert _resolve_notebook_name(None, "/tmp/stage__customer_NB_Stage") == "customer_NB_Stage"


def _make_error_result(nb_name: str) -> str:
    """Return a serialised ExecutionResult with has_error=True."""
    return ExecutionResult(
        status="error",
        has_error=True,
        error_details={
            "error_type": "RuntimeError",
            "error_message": f"{nb_name} failed",
            "traceback": "",
        },
    ).to_json()


def _make_success_result() -> str:
    return ExecutionResult(
        status="success",
        has_error=False,
        metrics=asdict(ExecutionMetrics(source_count=10, target_count=10)),
    ).to_json()


def _make_stage_context_str() -> str:
    """Minimal stage context JSON accepted by create_staging_main_function."""
    return json.dumps({
        "global_context": {
            "source_system": "SRC",
            "staging_table_path": "/tmp/staging/test",
            "data_storage_lakehouse_path": "/tmp/storage",
        },
        "scd_context": {"business_key_column": "id"},
        "staging_context": {"filter_date": "2024-01-01"},
        "logging_context": {
            "logging_level": "INFO",
            "log_file_name": "test_stage",
        },
        "runtime_context": {
            "correlation_id": "corr-test",
            "pipeline_name": "PL_Test",
            "application_name": "EDW",
        },
    })


# ============================================================================
# TestExecuteStagingPhasesSequential
# ============================================================================

class TestExecuteStagingPhasesSequential:
    """Sequential execution mode (parallel_execution_enabled=0)."""

    def test_sequential_single_stage_returns_path(self):
        ctx = _make_ctx(nb_names=["NB_A"])
        adapter = MockPlatformAdapter()
        executor = NotebookExecutor(adapter, _null_logger())

        tables = execute_staging_phases(ctx, executor, _null_logger())

        assert len(tables) == 1
        assert tables[0].endswith("__NB_A")

    def test_sequential_multi_stage_all_called(self):
        ctx = _make_ctx(nb_names=["NB_A", "NB_B"])
        adapter = MockPlatformAdapter()
        executor = NotebookExecutor(adapter, _null_logger())

        execute_staging_phases(ctx, executor, _null_logger())

        called_names = [call[0] for call in adapter.run_calls]
        assert "NB_A" in called_names
        assert "NB_B" in called_names

    def test_sequential_failure_raises_value_error(self):
        ctx = _make_ctx(nb_names=["NB_A"])
        adapter = MockPlatformAdapter(notebook_results={"NB_A": _make_error_result("NB_A")})
        executor = NotebookExecutor(adapter, _null_logger())

        with pytest.raises(ValueError, match="NB_A"):
            execute_staging_phases(ctx, executor, _null_logger())

    def test_sequential_correct_order(self):
        ctx = _make_ctx(nb_names=["NB_A", "NB_B", "NB_C"])
        adapter = MockPlatformAdapter()
        executor = NotebookExecutor(adapter, _null_logger())

        execute_staging_phases(ctx, executor, _null_logger())

        called_names = [call[0] for call in adapter.run_calls]
        assert called_names == ["NB_A", "NB_B", "NB_C"]


# ============================================================================
# TestExecuteStagingPhasesParallel
# ============================================================================

class TestExecuteStagingPhasesParallel:
    """Parallel execution mode (parallel_execution_enabled=1)."""

    def test_parallel_all_at_once(self):
        """All notebooks dispatched in a single parallel batch."""
        ctx = _make_ctx(nb_names=["NB_A", "NB_B"], parallel=1)
        adapter = MockPlatformAdapter()
        executor = NotebookExecutor(adapter, _null_logger())

        tables = execute_staging_phases(ctx, executor, _null_logger())

        called_names = [call[0] for call in adapter.run_calls]
        assert len(tables) == 2
        assert "NB_A" in called_names
        assert "NB_B" in called_names

    def test_parallel_batched(self):
        """max_parallel_staging=1 forces two sequential batches of one notebook each."""
        ctx = _make_ctx(nb_names=["NB_A", "NB_B"], parallel=1, max_parallel=1)
        adapter = MockPlatformAdapter()
        executor = NotebookExecutor(adapter, _null_logger())

        tables = execute_staging_phases(ctx, executor, _null_logger())

        # Both notebooks must be called; adapter records every run_notebook call
        called_names = [call[0] for call in adapter.run_calls]
        assert len(tables) == 2
        assert "NB_A" in called_names
        assert "NB_B" in called_names
        # Because max_parallel=1 < total=2, execution is batched: 2 batches of 1
        assert len(adapter.run_calls) == 2


# ============================================================================
# TestCreateStagingMainFunction
# ============================================================================

class TestCreateStagingMainFunction:
    """Factory-produced main() function for staging notebooks."""

    def test_returns_callable(self):
        adapter = MockPlatformAdapter()
        main = create_staging_main_function(lambda *a: None, adapter=adapter)
        assert callable(main)

    def test_success_path(self):
        mock_df = MagicMock()
        mock_df.count.return_value = 2
        mock_df.withColumn.return_value = mock_df

        def create_df(storage_path, staging_context, global_context, nb_name):
            return mock_df

        adapter = MockPlatformAdapter()
        # F.lit requires an active SparkContext — patch it out at the module level.
        mock_lit = MagicMock(return_value=MagicMock())
        with patch(
            "spark_quick_start.orchestration.staging_pipeline.F.lit",
            mock_lit,
        ), patch(
            "spark_quick_start.orchestration.staging_pipeline.write_staging_data",
            return_value=2,
        ), patch(
            "spark_quick_start.orchestration.staging_pipeline.delete_staging_data"
        ):
            main = create_staging_main_function(create_df, adapter=adapter)
            result = main(_make_stage_context_str())

        column_names = [c[0][0] for c in mock_df.withColumn.call_args_list]
        assert "NotebookName" in column_names
        assert "NB_BI_Notebook_Name" not in column_names
        assert result.status == "success"
        assert result.has_error is False
        assert result.metrics["source_count"] == 2

    def test_exception_in_create_df_returns_error(self):
        def create_df(storage_path, staging_context, global_context, nb_name):
            raise RuntimeError("source read failed")

        adapter = MockPlatformAdapter()
        with patch(
            "spark_quick_start.orchestration.staging_pipeline.delete_staging_data"
        ):
            main = create_staging_main_function(create_df, adapter=adapter)
            result = main(_make_stage_context_str())

        assert result.status == "error"
        assert result.has_error is True

    def test_correlation_id_in_result(self):
        mock_df = MagicMock()
        mock_df.count.return_value = 0
        mock_df.withColumn.return_value = mock_df

        def create_df(*args):
            return mock_df

        adapter = MockPlatformAdapter()
        mock_lit = MagicMock(return_value=MagicMock())
        with patch(
            "spark_quick_start.orchestration.staging_pipeline.F.lit",
            mock_lit,
        ), patch(
            "spark_quick_start.orchestration.staging_pipeline.write_staging_data",
            return_value=0,
        ), patch(
            "spark_quick_start.orchestration.staging_pipeline.delete_staging_data"
        ):
            main = create_staging_main_function(create_df, adapter=adapter)
            result = main(_make_stage_context_str())

        assert isinstance(result.correlation_id, str)
        assert len(result.correlation_id) > 0
