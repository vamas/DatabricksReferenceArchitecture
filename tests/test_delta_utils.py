"""
Tests for run_with_delta_retry, delete_staging_data, and write_staging_data.

No Spark required for retry and delete tests.
write_staging_data tests use a fully mocked DataFrame — delta-spark is NOT required.
"""
from __future__ import annotations

import logging
from pathlib import Path
import sys
from unittest.mock import MagicMock, patch

import pytest

# Ensure local src/ is importable in environments without editable installs.
repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

from spark_quick_start.orchestration.delta_utils import (
    delete_staging_data,
    run_with_delta_retry,
    write_staging_data,
)
from spark_quick_start.adapters.platform_adapter import MockPlatformAdapter


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _null_logger(name: str = "test_delta") -> logging.Logger:
    logger = logging.getLogger(name)
    logger.addHandler(logging.NullHandler())
    return logger


# ---------------------------------------------------------------------------
# TestRunWithDeltaRetry
# ---------------------------------------------------------------------------

class TestRunWithDeltaRetry:
    def test_succeeds_on_first_attempt(self):
        """op() returns 'ok' immediately; result=='ok', called once."""
        calls = []

        def op():
            calls.append(1)
            return "ok"

        result = run_with_delta_retry(op, max_attempts=3)
        assert result == "ok"
        assert len(calls) == 1

    def test_retries_on_concurrent_append(self):
        """op() raises DELTA_CONCURRENT_APPEND twice then returns 'ok'; result=='ok', called 3 times."""
        calls = []

        def op():
            calls.append(1)
            if len(calls) < 3:
                raise Exception("DELTA_CONCURRENT_APPEND error")
            return "ok"

        with patch("spark_quick_start.orchestration.delta_utils.time.sleep"):
            result = run_with_delta_retry(op, max_attempts=5, base_sleep=0.0)

        assert result == "ok"
        assert len(calls) == 3

    def test_raises_immediately_on_non_conflict(self):
        """op() raises ValueError('other'); re-raised without retry."""
        def op():
            raise ValueError("other")

        with pytest.raises(ValueError, match="other"):
            run_with_delta_retry(op, max_attempts=5)

    def test_raises_after_max_attempts(self):
        """op() always raises DELTA_CONCURRENT_APPEND; raises after max_attempts=3."""
        def op():
            raise Exception("DELTA_CONCURRENT_APPEND")

        with patch("spark_quick_start.orchestration.delta_utils.time.sleep"):
            with pytest.raises(Exception, match="DELTA_CONCURRENT_APPEND"):
                run_with_delta_retry(op, max_attempts=3, base_sleep=0.0)

    def test_max_attempts_respected(self):
        """Call count equals max_attempts when all attempts raise a conflict error."""
        calls = []

        def op():
            calls.append(1)
            raise Exception("DELTA_CONCURRENT_APPEND")

        with patch("spark_quick_start.orchestration.delta_utils.time.sleep"):
            with pytest.raises(Exception):
                run_with_delta_retry(op, max_attempts=3, base_sleep=0.0)

        assert len(calls) == 3


# ---------------------------------------------------------------------------
# TestDeleteStagingData
# ---------------------------------------------------------------------------

class TestDeleteStagingData:
    def test_calls_adapter_delete_path(self):
        """After call, adapter.deleted_paths contains the target path."""
        adapter = MockPlatformAdapter()
        delete_staging_data("/tmp/staging/entity", adapter, _null_logger())
        assert "/tmp/staging/entity" in adapter.deleted_paths

    def test_swallows_adapter_exception(self):
        """Adapter raises FileNotFoundError; delete_staging_data does NOT re-raise."""
        adapter = MockPlatformAdapter(raise_on_delete=True)
        # Must not raise — the function is best-effort
        delete_staging_data("/tmp/nonexistent", adapter, _null_logger())

    def test_logs_on_success(self):
        """No exception raised when logger is a MagicMock."""
        adapter = MockPlatformAdapter()
        mock_logger = MagicMock()
        delete_staging_data("/tmp/ok", adapter, mock_logger)  # should not raise
        mock_logger.info.assert_called()


# ---------------------------------------------------------------------------
# TestWriteStagingData
# ---------------------------------------------------------------------------

class TestWriteStagingData:
    def test_returns_row_count(self):
        """Mock df with count()==5; write_staging_data returns 5."""
        adapter = MockPlatformAdapter()
        df = MagicMock()
        df.cache.return_value = df
        df.count.return_value = 5
        result = write_staging_data(df, "/tmp/delta/entity", adapter, _null_logger())
        assert result == 5

    def test_unpersists_after_write(self):
        """df.unpersist() is called even when adapter.write_delta_overwrite raises."""
        adapter = MockPlatformAdapter()
        adapter.write_delta_overwrite = MagicMock(side_effect=RuntimeError("write failed"))
        df = MagicMock()
        cached = MagicMock()
        df.cache.return_value = cached

        with pytest.raises(RuntimeError, match="write failed"):
            write_staging_data(df, "/tmp/delta/entity", adapter, _null_logger())

        cached.unpersist.assert_called_once()


# ---------------------------------------------------------------------------
# TestWriteStagingDataWithAdapter
# ---------------------------------------------------------------------------

class TestWriteStagingDataWithAdapter:
    """write_staging_data now requires an adapter for UC/path routing."""

    def test_calls_adapter_write_delta_overwrite(self):
        """adapter.write_delta_overwrite is called with the staging path."""
        adapter = MockPlatformAdapter()
        df = MagicMock()
        df.cache.return_value = df
        df.count.return_value = 7

        result = write_staging_data(df, "/tmp/delta/entity", adapter, _null_logger())

        assert adapter.write_delta_overwrite_calls == [("/tmp/delta/entity", False)]
        assert result == 7

    def test_skips_cache_when_serverless(self):
        """When serverless=True, df.cache() and df.unpersist() are NOT called."""
        adapter = MockPlatformAdapter()
        df = MagicMock()
        df.count.return_value = 3

        write_staging_data(df, "/tmp/delta/entity", adapter, _null_logger(), serverless=True)

        df.cache.assert_not_called()
        df.unpersist.assert_not_called()

    def test_unpersists_after_write_raises(self):
        """df.unpersist() is called even when adapter.write_delta_overwrite raises."""
        adapter = MockPlatformAdapter()
        df = MagicMock()
        cached = MagicMock()
        df.cache.return_value = cached
        adapter.write_delta_overwrite = MagicMock(side_effect=RuntimeError("write failed"))

        with pytest.raises(RuntimeError, match="write failed"):
            write_staging_data(df, "/tmp/delta/entity", adapter, _null_logger())

        cached.unpersist.assert_called_once()

    def test_uc_name_routed_via_adapter(self):
        """UC name is passed directly to adapter.write_delta_overwrite — no path check in delta_utils."""
        adapter = MockPlatformAdapter()
        df = MagicMock()
        df.cache.return_value = df
        df.count.return_value = 2

        write_staging_data(
            df,
            "catalog.schema.Silver_Orders__NB_Stage",
            adapter,
            _null_logger(),
        )

        assert adapter.write_delta_overwrite_calls == [
            ("catalog.schema.Silver_Orders__NB_Stage", False)
        ]
