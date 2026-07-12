"""
tests/test_orchestration_models.py — Unit tests for orchestration/models.py.

No Spark required. All tests are pure Python.
"""
from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path
import sys

import pytest

# Ensure local src/ is importable in environments without editable installs.
repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

from spark_quick_start.orchestration.models import (
    Constants,
    ErrorDetails,
    ExecutionMetrics,
    ExecutionResult,
    GlobalContext,
    LoggingContext,
    RuntimeContext,
    SCDContext,
    StagingContext,
)


# ============================================================================
# CONSTANTS
# ============================================================================


class TestConstants:
    def test_scd_column_names(self):
        assert Constants.COL_ROW_KEY == "scdRowKey"
        assert Constants.COL_CURRENT_FLAG == "scdCurrentFlag"
        assert Constants.COL_DELETED_FLAG == "scdDeletedFlag"

    def test_flag_values(self):
        assert Constants.FLAG_CURRENT == "Y"
        assert Constants.FLAG_INACTIVE == "N"

    def test_exclude_columns(self):
        assert "NotebookName" in Constants.EXCLUDE_COLUMNS
        assert "NB_BI_Notebook_Name" not in Constants.EXCLUDE_COLUMNS


# ============================================================================
# ERROR DETAILS
# ============================================================================


class TestErrorDetails:
    def test_defaults(self):
        ed = ErrorDetails(error_type="ValueError", error_message="bad value")
        assert ed.traceback is None
        assert ed.context is None

    def test_full(self):
        ed = ErrorDetails(
            error_type="RuntimeError",
            error_message="something broke",
            traceback="Traceback (most recent call last):\n  ...",
            context={"key": "value"},
        )
        assert ed.error_type == "RuntimeError"
        assert ed.error_message == "something broke"
        assert "Traceback" in ed.traceback
        assert ed.context["key"] == "value"


# ============================================================================
# EXECUTION METRICS
# ============================================================================


class TestExecutionMetrics:
    def test_defaults(self):
        m = ExecutionMetrics()
        assert m.source_count == 0
        assert m.duration_seconds == 0.0
        assert m.hwm_value_before is None
        assert m.hwm_value_after is None

    def test_hwm_fields_in_asdict(self):
        m = ExecutionMetrics(
            hwm_value_before="2024-01-15T10:00:00",
            hwm_value_after="2024-06-04T12:30:00",
        )
        d = asdict(m)
        assert d["hwm_value_before"] == "2024-01-15T10:00:00"
        assert d["hwm_value_after"] == "2024-06-04T12:30:00"

    def test_hwm_none_serialises_as_null(self):
        m = ExecutionMetrics()
        d = json.loads(json.dumps(asdict(m)))
        assert d["hwm_value_before"] is None
        assert d["hwm_value_after"] is None

    def test_field_assignment(self):
        m = ExecutionMetrics()
        m.source_count = 42
        d = asdict(m)
        assert d["source_count"] == 42


# ============================================================================
# EXECUTION RESULT
# ============================================================================


class TestExecutionResult:
    def test_to_json_and_from_json(self):
        result = ExecutionResult(
            status="success",
            has_error=False,
            correlation_id="corr-abc",
        )
        json_str = result.to_json()
        restored = ExecutionResult.from_json(json_str)
        assert restored.status == "success"
        assert restored.has_error is False
        assert restored.correlation_id == "corr-abc"

    def test_from_json_unknown_fields_ignored(self):
        data = {
            "status": "success",
            "has_error": False,
            "correlation_id": "x",
            "future_unknown_field": "ignored",
        }
        # Must not raise
        r = ExecutionResult.from_json(json.dumps(data))
        assert r.status == "success"

    def test_has_error_true(self):
        result = ExecutionResult(status="error", has_error=True)
        json_str = result.to_json()
        data = json.loads(json_str)
        assert data["status"] == "error"
        assert data["has_error"] is True


# ============================================================================
# GLOBAL CONTEXT
# ============================================================================


class TestGlobalContext:
    def _make(self, overrides=None):
        data = {
            "catalog": "test_catalog",
            "entity_name": "Person",
            "source_system": "SRC",
            "target_table_path": "/tmp/target",
            "staging_table_path": "/tmp/stage",
        }
        if overrides:
            data.update(overrides)
        return GlobalContext(data)

    def test_required_fields_present(self):
        ctx = self._make()
        ctx.validate()  # must not raise

    def test_missing_entity_name_raises(self):
        ctx = self._make({"entity_name": ""})
        with pytest.raises(ValueError, match="entity_name"):
            ctx.validate()

    def test_missing_source_system_raises(self):
        ctx = self._make({"source_system": None})
        with pytest.raises(ValueError, match="source_system"):
            ctx.validate()

    def test_custom_params_excluded_from_reserved(self):
        ctx = self._make({"my_param": "my_value"})
        assert ctx.get_custom_param("my_param") == "my_value"
        # Reserved keys must NOT appear in custom_params
        assert "entity_name" not in ctx.custom_params

    def test_has_custom_param_true_and_false(self):
        ctx = self._make({"extra_key": "extra_val"})
        assert ctx.has_custom_param("extra_key") is True
        assert ctx.has_custom_param("nonexistent_key") is False

    def test_default_load_timestamp_set(self):
        ctx = self._make()
        assert ctx.load_timestamp
        assert isinstance(ctx.load_timestamp, str)
        assert len(ctx.load_timestamp) > 0

    def test_missing_catalog_raises(self):
        ctx = self._make({"catalog": ""})
        with pytest.raises(ValueError, match="catalog"):
            ctx.validate()

    def test_stale_parallel_execution_enabled_raises(self):
        with pytest.raises(ValueError, match="moved to runtime_context"):
            self._make({"parallel_execution_enabled": 1})


# ============================================================================
# STAGING CONTEXT
# ============================================================================


class TestStagingContext:
    def test_valid_stages(self):
        ctx = StagingContext({"stages": [{"nb_name": "NB_Stage_Person"}]})
        ctx.validate()  # must not raise

    def test_empty_stages_no_dqf_raises(self):
        ctx = StagingContext({"stages": []})
        with pytest.raises(ValueError, match="staging_context.stages"):
            ctx.validate(dqf={})

    def test_empty_stages_with_dqf_passes(self):
        ctx = StagingContext({"stages": []})
        ctx.validate(dqf={"x": 1})  # must not raise

    def test_stage_missing_nb_name_raises(self):
        ctx = StagingContext({"stages": [{"not_nb_name": "oops"}]})
        with pytest.raises(ValueError, match="nb_name"):
            ctx.validate()


# ============================================================================
# SCD CONTEXT
# ============================================================================


class TestSCDContext:
    def test_missing_business_key_raises(self):
        with pytest.raises(ValueError, match="business_key_column"):
            SCDContext({"business_key_column": ""})

    def test_blank_business_key_raises(self):
        with pytest.raises(ValueError, match="business_key_column"):
            SCDContext({"business_key_column": "  "})

    def test_defaults_from_constants(self):
        ctx = SCDContext({"business_key_column": "id"})
        assert ctx.source_system_column == Constants.COL_SOURCE_SYSTEM

    def test_load_type_default(self):
        ctx = SCDContext({"business_key_column": "id"})
        assert ctx.load_type == "Incremental"

    def test_scd_type_default(self):
        ctx = SCDContext({"business_key_column": "id"})
        assert ctx.scd_type == "scd2"


# ============================================================================
# RUNTIME CONTEXT
# ============================================================================


class TestRuntimeContext:
    def test_required_fields_present(self):
        ctx = RuntimeContext({
            "correlation_id": "corr-1",
            "pipeline_name": "PL_Test",
            "application_name": "EDW",
        })
        ctx.validate()  # must not raise

    def test_missing_correlation_id_raises(self):
        ctx = RuntimeContext({"pipeline_name": "PL_Test", "application_name": "EDW"})
        with pytest.raises(ValueError, match="correlation_id"):
            ctx.validate()

    def test_scd_append_only_default_false(self):
        ctx = RuntimeContext({
            "correlation_id": "c",
            "pipeline_name": "P",
            "application_name": "A",
        })
        assert ctx.scd_append_only is False

    def test_parallel_execution_disabled_by_default(self):
        ctx = RuntimeContext({"correlation_id": "c", "pipeline_name": "P", "application_name": "A"})
        assert ctx.parallel_execution_enabled is False

    def test_parallel_execution_enabled_from_int_1(self):
        ctx = RuntimeContext({"correlation_id": "c", "pipeline_name": "P", "application_name": "A", "parallel_execution_enabled": 1})
        assert ctx.parallel_execution_enabled is True

    def test_parallel_execution_int_0_is_false(self):
        ctx = RuntimeContext({"correlation_id": "c", "pipeline_name": "P", "application_name": "A", "parallel_execution_enabled": 0})
        assert ctx.parallel_execution_enabled is False


# ============================================================================
# LOGGING CONTEXT
# ============================================================================


class TestLoggingContext:
    def _make(self, overrides=None) -> LoggingContext:
        data = {"logging_level": "INFO", "log_file_name": "test_log", "log_file_dir": "/tmp/logs"}
        if overrides:
            data.update(overrides)
        return LoggingContext(data)

    def test_required_fields_present(self):
        ctx = self._make()
        ctx.validate()  # must not raise

    def test_missing_log_file_name_raises(self):
        ctx = LoggingContext({"logging_level": "INFO", "log_file_dir": "/tmp/logs"})
        with pytest.raises(ValueError, match="log_file_name"):
            ctx.validate()

    def test_verbose_default_false(self):
        ctx = self._make()
        assert ctx.verbose is False

    def test_verbose_true_from_payload(self):
        ctx = self._make({"verbose": True})
        assert ctx.verbose is True

    def test_verbose_false_explicit(self):
        ctx = self._make({"verbose": False})
        assert ctx.verbose is False

    def test_validate_passes_without_verbose(self):
        ctx = LoggingContext({"logging_level": "INFO", "log_file_name": "x", "log_file_dir": "/tmp"})
        ctx.validate()  # must not raise — verbose is optional


# ============================================================================
# STAGING CONTEXT PATH VALIDATION
# ============================================================================


class TestStagingContextPathValidation:
    def _make_ctx(self, stages):
        return StagingContext({"stages": stages})

    def test_path_absent_is_valid(self):
        ctx = self._make_ctx([{"nb_name": "NB_Stage"}])
        ctx.validate()  # should not raise

    def test_path_present_and_non_blank_is_valid(self):
        ctx = self._make_ctx([{"nb_name": "NB_Stage", "path": "customer_"}])
        ctx.validate()  # should not raise

    def test_path_present_but_blank_raises(self):
        ctx = self._make_ctx([{"nb_name": "NB_Stage", "path": ""}])
        with pytest.raises(ValueError, match="'path' is present but blank"):
            ctx.validate()

    def test_path_present_whitespace_only_raises(self):
        ctx = self._make_ctx([{"nb_name": "NB_Stage", "path": "   "}])
        with pytest.raises(ValueError, match="'path' is present but blank"):
            ctx.validate()
