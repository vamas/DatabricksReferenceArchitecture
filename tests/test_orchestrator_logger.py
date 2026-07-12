"""
Tests for OrchestratorLogger.

No Spark, no platform runtime required. All tests run locally.
"""
from __future__ import annotations

import logging
from pathlib import Path
import sys
from unittest.mock import MagicMock, call, patch

import pytest

# Ensure local src/ is importable in environments without editable installs.
repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

from spark_quick_start.logger import OrchestratorLogger
from spark_quick_start.logger.orchestrator_logger import _is_verbose_only
from spark_quick_start.adapters.platform_adapter import MockPlatformAdapter
from spark_quick_start.orchestration.models import LoggingContext


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _lc(name: str = "test_log", level: str = "INFO", dir_: str = "/tmp") -> LoggingContext:
    """Build a minimal LoggingContext suitable for all from_logging_context tests."""
    return LoggingContext({"log_file_name": name, "logging_level": level, "log_file_dir": dir_})


# ---------------------------------------------------------------------------
# TestOrchestratorLoggerPlainFallback
# ---------------------------------------------------------------------------

class TestOrchestratorLoggerPlainFallback:
    """OrchestratorLogger constructed without a LogSession falls back to a plain Python logger."""

    def test_init_no_log_session(self):
        """OrchestratorLogger() constructs without error."""
        OrchestratorLogger()  # must not raise

    def test_info_does_not_raise(self):
        """logger.info('msg') completes without exception."""
        logger = OrchestratorLogger(name="test_info")
        logger.info("msg")  # must not raise

    def test_warning_does_not_raise(self):
        """logger.warning('msg') completes without exception."""
        logger = OrchestratorLogger(name="test_warning")
        logger.warning("msg")  # must not raise

    def test_error_does_not_raise(self):
        """logger.error('msg') completes without exception."""
        logger = OrchestratorLogger(name="test_error")
        logger.error("msg")  # must not raise

    def test_debug_does_not_raise(self):
        """logger.debug('msg') completes without exception."""
        logger = OrchestratorLogger(name="test_debug", level="DEBUG")
        logger.debug("msg")  # must not raise

    def test_finalize_returns_empty_string(self):
        """finalize(success=True) returns '' when backed by a plain logger."""
        logger = OrchestratorLogger(name="test_finalize_ok")
        result = logger.finalize(success=True)
        assert result == ""

    def test_finalize_success_false_returns_empty_string(self):
        """finalize(success=False) returns '' when no LogSession is present."""
        logger = OrchestratorLogger(name="test_finalize_fail")
        result = logger.finalize(success=False)
        assert result == ""


# ---------------------------------------------------------------------------
# TestOrchestratorLoggerWithLogSession
# ---------------------------------------------------------------------------

class TestOrchestratorLoggerWithLogSession:
    """OrchestratorLogger delegates to a log_session when one is injected."""

    def _make_with_session(self) -> tuple[OrchestratorLogger, MagicMock]:
        mock_session = MagicMock()
        logger = OrchestratorLogger(name="test_with_session", log_session=mock_session)
        return logger, mock_session

    def test_delegates_info_to_log_session(self):
        """After logger.info('msg'), log_session.info is called."""
        logger, session = self._make_with_session()
        logger.info("test message")
        assert session.info.called

    def test_delegates_error_to_log_session(self):
        """After logger.error('msg'), log_session.error is called."""
        logger, session = self._make_with_session()
        logger.error("something broke")
        assert session.error.called

    def test_finalize_calls_session_finalize(self):
        """finalize() calls log_session.finalize(success=...) directly.

        Uses the LogSession instance directly rather than the fabric_logging
        global singleton (finalize_logs / get_logs_json) so each orchestrator
        run gets a fresh session regardless of kernel lifetime.
        """
        mock_session = MagicMock()
        mock_session.finalize.return_value = '{"entries": []}'
        logger = OrchestratorLogger(name="test_finalize_session", log_session=mock_session)

        result = logger.finalize(success=True)

        mock_session.finalize.assert_called_once_with(success=True)
        assert result == '{"entries": []}'

    def test_finalize_log_session_failure_returns_empty_string(self):
        """When log_session.finalize() raises, finalize() returns '' without re-raising."""
        mock_session = MagicMock()
        mock_session.finalize.side_effect = RuntimeError("log failure")
        logger = OrchestratorLogger(name="test_finalize_exc", log_session=mock_session)

        result = logger.finalize(success=True)

        assert result == ""


# ---------------------------------------------------------------------------
# TestOrchestratorLoggerFromLoggingContext
# ---------------------------------------------------------------------------

class TestOrchestratorLoggerFromLoggingContext:
    """OrchestratorLogger.from_logging_context factory."""

    def test_from_logging_context_with_none_persistence(self):
        """MockPlatformAdapter returns None from get_log_persistence_adapter;
        result is OrchestratorLogger with no log_session; finalize returns ''."""
        adapter = MockPlatformAdapter()
        # MockPlatformAdapter.get_log_persistence_adapter() returns None by default (inherited)
        lc = _lc()
        logger = OrchestratorLogger.from_logging_context(lc, correlation_id="corr-1", adapter=adapter)
        assert isinstance(logger, OrchestratorLogger)
        assert logger._log_session is None
        assert logger.finalize(success=True) == ""

    def test_from_logging_context_sets_name(self):
        """The logger name comes from logging_context.log_file_name."""
        adapter = MockPlatformAdapter()
        lc = _lc(name="my_pipeline_log")
        logger = OrchestratorLogger.from_logging_context(lc, correlation_id="c1", adapter=adapter)
        assert logger._name == "my_pipeline_log"

    def test_from_logging_context_verbose_propagated(self):
        """verbose=True on LoggingContext is forwarded to the OrchestratorLogger."""
        adapter = MockPlatformAdapter()
        lc = LoggingContext({"log_file_name": "x", "logging_level": "INFO",
                             "log_file_dir": "/tmp", "verbose": True})
        logger = OrchestratorLogger.from_logging_context(lc, correlation_id="c1", adapter=adapter)
        assert logger._verbose is True

    def test_from_logging_context_verbose_default_false(self):
        """verbose defaults to False when not in LoggingContext payload."""
        adapter = MockPlatformAdapter()
        lc = _lc()
        logger = OrchestratorLogger.from_logging_context(lc, correlation_id="c1", adapter=adapter)
        assert logger._verbose is False


# ---------------------------------------------------------------------------
# TestVerboseFilter
# ---------------------------------------------------------------------------

class TestVerboseFilter:
    """OrchestratorLogger respects the verbose flag when deciding what to emit."""

    def _make(self, verbose: bool = False) -> tuple[OrchestratorLogger, MagicMock]:
        mock_session = MagicMock()
        logger = OrchestratorLogger(name="vf_test", log_session=mock_session, verbose=verbose)
        return logger, mock_session

    def test_verbose_false_suppresses_verbose_only_msg(self):
        """Non-verbose mode: 'Pre-merge version' is suppressed."""
        logger, session = self._make(verbose=False)
        logger.info("Pre-merge version: 5")
        session.info.assert_not_called()

    def test_verbose_true_logs_verbose_only_msg(self):
        """Verbose mode: 'Pre-merge version' is emitted."""
        logger, session = self._make(verbose=True)
        logger.info("Pre-merge version: 5")
        session.info.assert_called_once()

    def test_non_verbose_mode_logs_always_on_msg(self):
        """Non-verbose mode: 'SCD2 merge completed' passes through."""
        logger, session = self._make(verbose=False)
        logger.info("SCD2 merge completed")
        session.info.assert_called_once()

    def test_important_true_bypasses_verbose_filter(self):
        """important=True emits even a verbose-only message."""
        logger, session = self._make(verbose=False)
        logger.info("Pre-merge version: 5", important=True)
        session.info.assert_called_once()

    def test_error_bypasses_verbose_filter(self):
        """error() is always emitted regardless of verbose setting."""
        logger, session = self._make(verbose=False)
        logger.error("something broke")
        session.error.assert_called_once()

    def test_warning_bypasses_verbose_filter(self):
        """warning() is always emitted regardless of verbose setting."""
        logger, session = self._make(verbose=False)
        logger.warning("hwm capture failed")
        session.warning.assert_called_once()

    def test_debug_suppressed_in_non_verbose(self):
        """debug() messages are always suppressed when verbose=False."""
        logger, session = self._make(verbose=False)
        logger.debug("internal state dump")
        session.debug.assert_not_called()

    def test_debug_emitted_in_verbose_mode(self):
        """debug() messages are emitted when verbose=True."""
        logger, session = self._make(verbose=True)
        logger.debug("internal state dump")
        session.debug.assert_called_once()

    def test_metrics_bypass_verbose_filter(self):
        """metrics=[...] on info() short-circuits the verbose filter."""
        logger, session = self._make(verbose=False)
        logger.info("Source records: 42", metrics=[{"metricName": "count", "metricValue": 42}])
        session.info.assert_called_once()

    def test_tags_forwarded_to_session(self):
        """tags dict is forwarded via extra= to the log session."""
        logger, session = self._make(verbose=True)
        logger.info("SCD2 merge completed", tags={"entity": "Person"})
        _, call_kwargs = session.info.call_args
        extra = call_kwargs.get("extra", {}) or {}
        assert extra.get("tags") == {"entity": "Person"}

    def test_metrics_forwarded_to_session(self):
        """metrics list is forwarded via extra= to the log session."""
        logger, session = self._make(verbose=True)
        metrics = [{"metricName": "inserted", "metricValue": 10}]
        logger.info("Merge stats", metrics=metrics)
        _, call_kwargs = session.info.call_args
        extra = call_kwargs.get("extra", {}) or {}
        assert extra.get("metrics") == metrics

    def test_no_extra_when_no_tags_or_metrics(self):
        """When tags and metrics are both None, extra=None is passed."""
        logger, session = self._make(verbose=True)
        logger.info("SCD2 merge completed")
        _, call_kwargs = session.info.call_args
        assert call_kwargs.get("extra") is None


# ---------------------------------------------------------------------------
# TestIsVerboseOnlyHeuristic
# ---------------------------------------------------------------------------

class TestIsVerboseOnlyHeuristic:
    """Direct unit tests for the _is_verbose_only() pure function."""

    def test_merge_candidates_is_verbose_only(self):
        assert _is_verbose_only("Merge candidates registered as temp view: v_merge") is True

    def test_merge_completed_is_always_on(self):
        assert _is_verbose_only("SCD2 merge completed") is False

    def test_staging_complete_is_always_on(self):
        assert _is_verbose_only("Staging complete: 42 rows in 3.1s") is False

    def test_all_staging_phases_completed_is_always_on(self):
        assert _is_verbose_only("All staging phases completed") is False

    def test_pre_merge_version_is_verbose_only(self):
        assert _is_verbose_only("Pre-merge version: 5") is True

    def test_spark_runtime_json_is_verbose_only(self):
        assert _is_verbose_only('{"execution_stage": "pre-staging", "app": "spark"}') is True

    def test_source_records_is_verbose_only(self):
        assert _is_verbose_only("Source records: 1024") is True

    def test_executing_stage_is_verbose_only(self):
        assert _is_verbose_only("Executing stage 1/3: NB_Person") is True

    def test_executing_phases_mode_is_always_on(self):
        assert _is_verbose_only("Executing 3 staging phase(s) — mode: SEQUENTIAL") is False

    def test_metrics_present_overrides_verbose_classification(self):
        assert _is_verbose_only("Pre-merge version: 5",
                                metrics=[{"metricName": "ver", "metricValue": 5}]) is False

    def test_unknown_message_defaults_to_always_on(self):
        assert _is_verbose_only("doing something completely unknown") is False

    def test_case_insensitive(self):
        assert _is_verbose_only("PRE-MERGE VERSION: 10") is True
        assert _is_verbose_only("SCD2 MERGE COMPLETED") is False
