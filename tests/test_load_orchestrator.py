"""
Tests for LoadOrchestrator from orchestration/orchestrator.py
=============================================================

Coverage:
  - __init__: adapter resolution from platform string; explicit adapter injection
  - _resolve_adapter: fabric / local / unknown
  - run(): parse failure, empty-stages-no-dqf guard, success path (mocked pipeline),
    HWM propagation into metrics

No live Delta tables or cloud workspace is required.  All heavy pipeline
functions (log_runtime, get_high_watermark, load_target_dataframe, etc.)
are patched out in each test so only the orchestrator wiring is exercised.
"""
from __future__ import annotations

import json
from pathlib import Path
import sys
import types
from dataclasses import asdict
from unittest.mock import MagicMock, patch

import pytest

# Ensure local src/ is importable in environments without editable installs.
repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

# ---------------------------------------------------------------------------
# Stub the 'delta' package before any library code is imported.
# delta-spark is not installed in the local dev/CI environment; all tests
# that exercise run() already patch the relevant helpers so the stubs below
# are only needed to satisfy the `from delta.tables import DeltaTable` lazy
# import inside orchestrator.run().
# ---------------------------------------------------------------------------
if "delta" not in sys.modules:
    _delta_stub = types.ModuleType("delta")
    _delta_tables_stub = types.ModuleType("delta.tables")

    class _MockDeltaTable:
        @staticmethod
        def isDeltaTable(spark, path):
            return False

        @staticmethod
        def forPath(spark, path):
            return MagicMock()

    _delta_tables_stub.DeltaTable = _MockDeltaTable
    _delta_stub.tables = _delta_tables_stub
    sys.modules["delta"] = _delta_stub
    sys.modules["delta.tables"] = _delta_tables_stub

from spark_quick_start.adapters.platform_adapter import MockPlatformAdapter
from spark_quick_start.orchestration import LoadOrchestrator
from spark_quick_start.orchestration.models import ExecutionMetrics, ExecutionResult


# ============================================================================
# HELPERS
# ============================================================================

def _ctx_json(
    entity: str = "Person",
    nb_names=None,
    has_dqf: bool = False,
) -> str:
    """Return a minimal valid load context JSON string."""
    stages = [{"nb_name": n} for n in (nb_names or ["NB_Stage_Person"])]
    d = {
        "global_context": {
            "catalog": "test_catalog",
            "entity_name": entity,
            "source_system": "SRC",
            "target_table_path": "/tmp/target",
            "staging_table_path": "/tmp/stage",
        },
        "staging_context": {"stages": stages},
        "scd_context": {"business_key_column": "id"},
        "runtime_context": {
            "correlation_id": "corr-xyz",
            "pipeline_name": "PL_Person",
            "application_name": "EDW",
        },
        "logging_context": {
            "logging_level": "INFO",
            "log_file_name": "test_log",
            "log_file_dir": "/tmp/logs",
        },
    }
    if has_dqf:
        d["dqf_context"] = {"script": "SELECT 1"}
    return json.dumps(d)


def _empty_stages_json() -> str:
    """Context JSON with no staging phases and no dqf_context."""
    return json.dumps({
        "global_context": {
            "catalog": "test_catalog",
            "entity_name": "E",
            "source_system": "S",
            "target_table_path": "/t",
            "staging_table_path": "/s",
        },
        "staging_context": {"stages": []},
        "scd_context": {"business_key_column": "id"},
        "runtime_context": {
            "correlation_id": "c",
            "pipeline_name": "P",
            "application_name": "A",
        },
        "logging_context": {
            "logging_level": "INFO",
            "log_file_name": "l",
            "log_file_dir": "/tmp",
        },
    })


# Patch targets for the run() success path
_LOAD_PIPELINE = "spark_quick_start.orchestration.orchestrator"


# ============================================================================
# TestLoadOrchestratorInit
# ============================================================================

class TestLoadOrchestratorInit:
    """Adapter resolution and __init__ guard rails."""

    def test_unknown_platform_raises_value_error(self):
        spark = MagicMock()
        with pytest.raises(ValueError, match="unknown"):
            LoadOrchestrator(
                load_context_json=_ctx_json(),
                spark=spark,
                platform="unknown_platform",
            )

    def test_explicit_adapter_bypasses_platform_string(self):
        """When adapter is injected, the platform string is ignored — no ValueError."""
        spark = MagicMock()
        adapter = MockPlatformAdapter()
        # "bad_platform" would raise if _resolve_adapter were called
        orch = LoadOrchestrator(
            load_context_json=_ctx_json(),
            spark=spark,
            adapter=adapter,
            platform="bad_platform",
        )
        assert orch._adapter is adapter

    def test_resolve_fabric_adapter(self):
        from spark_quick_start.adapters.fabric_adapter import FabricAdapter
        adapter = LoadOrchestrator._resolve_adapter("fabric")
        assert isinstance(adapter, FabricAdapter)

    def test_resolve_local_adapter(self):
        from spark_quick_start.adapters.local_adapter import LocalAdapter
        adapter = LoadOrchestrator._resolve_adapter("local")
        assert isinstance(adapter, LocalAdapter)


# ============================================================================
# TestLoadOrchestratorRun
# ============================================================================

class TestLoadOrchestratorRun:
    """run() method — all heavy I/O mocked, only orchestrator wiring is tested."""

    def _make_orch(self, ctx_json: str, spark=None) -> LoadOrchestrator:
        if spark is None:
            spark = MagicMock()
        return LoadOrchestrator(
            load_context_json=ctx_json,
            spark=spark,
            adapter=MockPlatformAdapter(),
        )

    def _run_with_mocked_pipeline(self, orch, staging_df=None, hwm_before=None, hwm_after=None):
        """Run orch.run() with _run_pipeline mocked out (no Spark, no staging)."""
        from spark_quick_start.orchestration.transformers.native_scd import NativeSCDMergeTransformer
        from spark_quick_start.orchestration.transformers.state import PipelineState
        from spark_quick_start.orchestration.transformers.base import SourceTransformer

        mock_state = PipelineState(df=MagicMock())
        mock_source = MagicMock(spec=SourceTransformer)

        # Pre-wire SCD transformer with canned metrics
        scd_tx = NativeSCDMergeTransformer()
        scd_tx.inserted = 5
        scd_tx.updated = 2
        scd_tx.hwm_before = hwm_before
        scd_tx.hwm_after = hwm_after
        scd_tx.hwm_column = "scdEffectiveFrom"

        orch._transformers = [mock_source, scd_tx]

        with patch(f"{_LOAD_PIPELINE}.LoadContextManager") as MockCtxMgr, \
             patch("spark_quick_start.orchestration.orchestrator.OrchestratorLogger") as MockLogger, \
             patch("spark_quick_start.orchestration.load_pipeline.log_runtime"), \
             patch.object(LoadOrchestrator, '_run_pipeline', return_value=mock_state):

            mock_ctx = MagicMock()
            mock_ctx.runtime_ctx.correlation_id = "corr-xyz"
            mock_ctx.global_ctx.entity_name = "Person"
            mock_ctx.global_ctx.target_table_path = "/tmp/target"
            mock_ctx.global_ctx.staging_table_path = "/tmp/stage"
            mock_ctx.global_ctx.source_system = "SRC"
            mock_ctx.global_ctx.staging_table_schema = {}
            mock_ctx.scd_ctx.scd_type = "scd2"
            mock_ctx.scd_ctx.business_key_column = "id"
            mock_ctx.scd_ctx.load_type = "Incremental"
            mock_ctx.runtime_ctx.scd_append_only = False
            mock_ctx.staging_ctx.stages = [{"nb_name": "NB_Stage_Person"}]
            mock_ctx.dqf = {}
            MockCtxMgr.return_value = mock_ctx

            mock_logger_instance = MagicMock()
            mock_logger_instance.finalize.return_value = ""
            MockLogger.from_logging_context.return_value = mock_logger_instance
            MockLogger.return_value = mock_logger_instance

            return orch.run()

    # ── Individual test cases ───────────────────────────────────────────────

    def test_run_returns_execution_result(self):
        orch = self._make_orch(_ctx_json())
        result = self._run_with_mocked_pipeline(orch)
        assert isinstance(result, ExecutionResult)
        assert result.status == "success"
        assert result.has_error is False

    def test_run_parse_failure_returns_error_result(self):
        """Malformed JSON causes run() to return an error ExecutionResult, not raise."""
        spark = MagicMock()
        orch = LoadOrchestrator(
            load_context_json="{not valid json",
            spark=spark,
            adapter=MockPlatformAdapter(),
        )
        result = orch.run()
        assert result.status == "error"
        assert result.has_error is True

    def test_run_empty_stages_no_dqf_returns_error(self):
        """
        No staging phases and no dqf_context: validate_all() raises.
        run() must return an error result whose error_message references the missing stages.
        """
        spark = MagicMock()
        orch = LoadOrchestrator(
            load_context_json=_empty_stages_json(),
            spark=spark,
            adapter=MockPlatformAdapter(),
        )
        result = orch.run()
        assert result.has_error is True
        # Either validate_all raises ("staging_context.stages") or
        # _execute_data_acquisition raises ("nothing to execute") — both are valid.
        error_msg = result.error_details.get("error_message", "")
        assert "staging" in error_msg.lower() or "nothing to execute" in error_msg

    def test_run_hwm_captured_in_metrics(self):
        """HWM before and after the merge are forwarded into metrics."""
        orch = self._make_orch(_ctx_json())
        result = self._run_with_mocked_pipeline(
            orch,
            hwm_before="2024-01-01",
            hwm_after="2024-06-01",
        )
        assert result.metrics["hwm_value_before"] == "2024-01-01"
        assert result.metrics["hwm_value_after"] == "2024-06-01"
