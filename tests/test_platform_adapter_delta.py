"""
Tests for _is_uc_name and the four default adapter Delta methods.

No Spark or Delta runtime required — DataFrame/SparkSession are mocked.
"""
from __future__ import annotations

from pathlib import Path
import sys
from unittest.mock import MagicMock, patch

import pytest

# Ensure local src/ is importable in environments without editable installs.
repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

from spark_quick_start.adapters.platform_adapter import (
    MockPlatformAdapter,
    _is_uc_name,
)


# ---------------------------------------------------------------------------
# _is_uc_name
# ---------------------------------------------------------------------------

class TestIsUcName:
    def test_absolute_unix_path(self):
        assert _is_uc_name("/mnt/delta/entity") is False

    def test_abfss_uri(self):
        assert _is_uc_name("abfss://container@account.dfs.core.windows.net/path") is False

    def test_dbfs_uri(self):
        assert _is_uc_name("dbfs:/user/hive/warehouse/entity") is False

    def test_s3_uri(self):
        assert _is_uc_name("s3://bucket/prefix/entity") is False

    def test_windows_drive_path(self):
        assert _is_uc_name("C:\\Users\\data\\entity") is False

    def test_unc_path(self):
        assert _is_uc_name("\\\\server\\share\\entity") is False

    def test_three_part_uc_name(self):
        assert _is_uc_name("catalog.schema.table") is True

    def test_three_part_uc_name_with_underscores(self):
        assert _is_uc_name("my_catalog.my_schema.my_table__NB_Stage") is True

    def test_three_part_uc_name_with_numbers(self):
        assert _is_uc_name("dbx_test_ca_01_7405617526458037.stage.Silver_Orders") is True


# ---------------------------------------------------------------------------
# MockPlatformAdapter.read_delta
# ---------------------------------------------------------------------------

class TestMockAdapterReadDelta:
    def test_returns_configured_dataframe(self):
        mock_df = MagicMock()
        adapter = MockPlatformAdapter(delta_read_result=mock_df)
        spark = MagicMock()
        result = adapter.read_delta(spark, "catalog.schema.table")
        assert result is mock_df

    def test_records_call(self):
        adapter = MockPlatformAdapter()
        spark = MagicMock()
        adapter.read_delta(spark, "/tmp/delta/entity")
        assert adapter.read_delta_calls == ["/tmp/delta/entity"]


# ---------------------------------------------------------------------------
# MockPlatformAdapter.write_delta_overwrite
# ---------------------------------------------------------------------------

class TestMockAdapterWriteDeltaOverwrite:
    def test_records_call(self):
        adapter = MockPlatformAdapter()
        df = MagicMock()
        adapter.write_delta_overwrite(df, "catalog.schema.table")
        assert adapter.write_delta_overwrite_calls == [("catalog.schema.table", False)]

    def test_records_overwrite_schema_flag(self):
        adapter = MockPlatformAdapter()
        df = MagicMock()
        adapter.write_delta_overwrite(df, "/tmp/staging", overwrite_schema=True)
        assert adapter.write_delta_overwrite_calls == [("/tmp/staging", True)]


# ---------------------------------------------------------------------------
# MockPlatformAdapter.delta_table_exists
# ---------------------------------------------------------------------------

class TestMockAdapterDeltaTableExists:
    def test_returns_false_by_default(self):
        adapter = MockPlatformAdapter()
        spark = MagicMock()
        assert adapter.delta_table_exists(spark, "catalog.schema.table") is False

    def test_returns_true_when_configured(self):
        adapter = MockPlatformAdapter(existing_tables={"catalog.schema.table"})
        spark = MagicMock()
        assert adapter.delta_table_exists(spark, "catalog.schema.table") is True

    def test_records_call(self):
        adapter = MockPlatformAdapter()
        spark = MagicMock()
        adapter.delta_table_exists(spark, "/tmp/delta/entity")
        assert adapter.delta_table_exists_calls == ["/tmp/delta/entity"]


# ---------------------------------------------------------------------------
# Default PlatformAdapter.read_delta routing
# ---------------------------------------------------------------------------

class TestDefaultReadDeltaRouting:
    def test_uc_name_uses_spark_table(self):
        """UC name → spark.table(identifier), not spark.read.format().load()"""
        from spark_quick_start.adapters.platform_adapter import PlatformAdapter

        class ConcreteAdapter(PlatformAdapter):
            def run_notebook(self, name, timeout, args): ...
            def run_notebooks_parallel(self, dag): ...
            def delete_path(self, path): ...
            def get_current_notebook_name(self): ...

        adapter = ConcreteAdapter()
        spark = MagicMock()
        expected_df = MagicMock()
        spark.table.return_value = expected_df

        result = adapter.read_delta(spark, "catalog.schema.table")

        spark.table.assert_called_once_with("catalog.schema.table")
        spark.read.format.assert_not_called()
        assert result is expected_df

    def test_path_uses_spark_read_load(self):
        """Filesystem path → spark.read.format('delta').load(path)"""
        from spark_quick_start.adapters.platform_adapter import PlatformAdapter

        class ConcreteAdapter(PlatformAdapter):
            def run_notebook(self, name, timeout, args): ...
            def run_notebooks_parallel(self, dag): ...
            def delete_path(self, path): ...
            def get_current_notebook_name(self): ...

        adapter = ConcreteAdapter()
        spark = MagicMock()
        expected_df = MagicMock()
        spark.read.format.return_value.load.return_value = expected_df

        result = adapter.read_delta(spark, "/tmp/delta/entity")

        spark.read.format.assert_called_once_with("delta")
        spark.read.format.return_value.load.assert_called_once_with("/tmp/delta/entity")
        assert result is expected_df


# ---------------------------------------------------------------------------
# Default PlatformAdapter.delta_table_exists routing
# ---------------------------------------------------------------------------

class TestDefaultDeltaTableExistsRouting:
    def test_uc_name_uses_catalog_table_exists(self):
        from spark_quick_start.adapters.platform_adapter import PlatformAdapter

        class ConcreteAdapter(PlatformAdapter):
            def run_notebook(self, name, timeout, args): ...
            def run_notebooks_parallel(self, dag): ...
            def delete_path(self, path): ...
            def get_current_notebook_name(self): ...

        adapter = ConcreteAdapter()
        spark = MagicMock()
        spark.catalog.tableExists.return_value = True

        result = adapter.delta_table_exists(spark, "catalog.schema.table")

        spark.catalog.tableExists.assert_called_once_with("catalog.schema.table")
        assert result is True

    def test_path_uses_delta_is_delta_table(self):
        from spark_quick_start.adapters.platform_adapter import PlatformAdapter

        class ConcreteAdapter(PlatformAdapter):
            def run_notebook(self, name, timeout, args): ...
            def run_notebooks_parallel(self, dag): ...
            def delete_path(self, path): ...
            def get_current_notebook_name(self): ...

        adapter = ConcreteAdapter()
        spark = MagicMock()

        with patch("spark_quick_start.adapters.platform_adapter.DeltaTable") as mock_dt:
            mock_dt.isDeltaTable.return_value = True
            result = adapter.delta_table_exists(spark, "/tmp/delta/entity")

        mock_dt.isDeltaTable.assert_called_once_with(spark, "/tmp/delta/entity")
        assert result is True

    def test_exception_returns_false(self):
        from spark_quick_start.adapters.platform_adapter import PlatformAdapter

        class ConcreteAdapter(PlatformAdapter):
            def run_notebook(self, name, timeout, args): ...
            def run_notebooks_parallel(self, dag): ...
            def delete_path(self, path): ...
            def get_current_notebook_name(self): ...

        adapter = ConcreteAdapter()
        spark = MagicMock()
        spark.catalog.tableExists.side_effect = Exception("catalog error")

        result = adapter.delta_table_exists(spark, "catalog.schema.table")
        assert result is False


# ---------------------------------------------------------------------------
# Default PlatformAdapter.write_delta_overwrite routing
# ---------------------------------------------------------------------------

class TestDefaultWriteDeltaOverwriteRouting:
    def _make_adapter(self):
        from spark_quick_start.adapters.platform_adapter import PlatformAdapter

        class ConcreteAdapter(PlatformAdapter):
            def run_notebook(self, name, timeout, args): ...
            def run_notebooks_parallel(self, dag): ...
            def delete_path(self, path): ...
            def get_current_notebook_name(self): ...

        return ConcreteAdapter()

    def test_uc_name_uses_save_as_table(self):
        """UC name → writer.saveAsTable(identifier)"""
        adapter = self._make_adapter()
        df = MagicMock()
        writer = MagicMock()
        df.write.format.return_value.mode.return_value = writer
        writer.option.return_value = writer

        adapter.write_delta_overwrite(df, "catalog.schema.table")

        writer.saveAsTable.assert_called_once_with("catalog.schema.table")
        writer.save.assert_not_called()

    def test_path_uses_save(self):
        """Filesystem path → writer.save(identifier)"""
        adapter = self._make_adapter()
        df = MagicMock()
        writer = MagicMock()
        df.write.format.return_value.mode.return_value = writer
        writer.option.return_value = writer

        adapter.write_delta_overwrite(df, "/tmp/delta/entity")

        writer.save.assert_called_once_with("/tmp/delta/entity")
        writer.saveAsTable.assert_not_called()

    def test_overwrite_schema_option_applied(self):
        """overwrite_schema=True → writer.option('overwriteSchema', 'true') called"""
        adapter = self._make_adapter()
        df = MagicMock()
        writer = MagicMock()
        df.write.format.return_value.mode.return_value = writer
        writer.option.return_value = writer

        adapter.write_delta_overwrite(df, "/tmp/delta/entity", overwrite_schema=True)

        writer.option.assert_called_once_with("overwriteSchema", "true")


# ---------------------------------------------------------------------------
# Default PlatformAdapter.resolve_delta_table routing
# ---------------------------------------------------------------------------

class TestDefaultResolveDeltaTableRouting:
    def _make_adapter(self):
        from spark_quick_start.adapters.platform_adapter import PlatformAdapter

        class ConcreteAdapter(PlatformAdapter):
            def run_notebook(self, name, timeout, args): ...
            def run_notebooks_parallel(self, dag): ...
            def delete_path(self, path): ...
            def get_current_notebook_name(self): ...

        return ConcreteAdapter()

    def test_uc_name_uses_for_name(self):
        """UC name → DeltaTable.forName(spark, identifier)"""
        adapter = self._make_adapter()
        spark = MagicMock()

        with patch("spark_quick_start.adapters.platform_adapter.DeltaTable") as mock_dt:
            adapter.resolve_delta_table(spark, "catalog.schema.table")

        mock_dt.forName.assert_called_once_with(spark, "catalog.schema.table")
        mock_dt.forPath.assert_not_called()

    def test_path_uses_for_path(self):
        """Filesystem path → DeltaTable.forPath(spark, identifier)"""
        adapter = self._make_adapter()
        spark = MagicMock()

        with patch("spark_quick_start.adapters.platform_adapter.DeltaTable") as mock_dt:
            adapter.resolve_delta_table(spark, "/tmp/delta/entity")

        mock_dt.forPath.assert_called_once_with(spark, "/tmp/delta/entity")
        mock_dt.forName.assert_not_called()

    def test_raises_when_delta_not_installed(self):
        """When DeltaTable is None (delta-spark not installed), raises RuntimeError."""
        adapter = self._make_adapter()
        spark = MagicMock()

        with patch("spark_quick_start.adapters.platform_adapter.DeltaTable", None):
            with pytest.raises(RuntimeError, match="delta-spark is not installed"):
                adapter.resolve_delta_table(spark, "/tmp/delta/entity")
