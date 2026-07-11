"""
platform_adapter.py — PlatformAdapter ABC and MockPlatformAdapter.

Contains: PlatformAdapter abstract base class, MockPlatformAdapter test double.
Does NOT contain: any platform-specific SDK imports (notebookutils, dbutils, mssparkutils).
    Contains: default Delta routing methods (read_delta, write_delta_overwrite,
    delta_table_exists, resolve_delta_table) that dispatch based on identifier type.

Usage (testing)::

    from spark_quick_start.adapters.platform_adapter import MockPlatformAdapter
    from spark_quick_start.orchestration.models import ExecutionResult, ExecutionMetrics
    from dataclasses import asdict

    adapter = MockPlatformAdapter(
        notebook_results={
            "NB_Stage_Orders": ExecutionResult(
                status="success", has_error=False,
                metrics=asdict(ExecutionMetrics(source_count=10, target_count=10))
            ).to_json()
        }
    )
    assert adapter.run_calls == []
"""
from __future__ import annotations

import ntpath
from abc import ABC, abstractmethod
from dataclasses import asdict
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple
if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

_PATH_PREFIXES = ("/", "abfss://", "wasbs://", "s3://", "s3a://", "gs://", "dbfs:/", "file:")

try:
    from delta.tables import DeltaTable  # type: ignore  # noqa: F401
except ImportError:
    DeltaTable = None  # type: ignore


def _is_uc_name(identifier: str) -> bool:
    """Return True when *identifier* looks like a Unity Catalog name.

    Returns True for any string that is not an absolute filesystem path or URI.
    This includes three-part UC names (``catalog.schema.table``), two-part names
    (``schema.table``), and bare table names (``table``). Callers that need strict
    three-part validation must check separately.
    """
    if any(identifier.startswith(p) for p in _PATH_PREFIXES):
        return False
    drive, _ = ntpath.splitdrive(identifier)
    if drive:
        return False
    if identifier.startswith("\\\\"):
        return False
    return True


class PlatformAdapter(ABC):
    """Abstract adapter for platform-specific operations.

    Implement this interface for each target platform so the orchestration
    logic stays platform-agnostic and fully unit-testable.

    All platform runtime calls (notebook execution, filesystem, notebook exit,
    log persistence adapter resolution) go through this interface. Core
    orchestration modules import only this ABC; concrete implementations live
    in separate files and are never imported from core modules.
    """

    @abstractmethod
    def run_notebook(self, name: str, timeout: int, args: Dict[str, Any]) -> str:
        """Run a notebook synchronously. Return the exit value as a JSON string."""

    @abstractmethod
    def run_notebooks_parallel(self, dag: Dict[str, Any]) -> Dict[str, Any]:
        """Run multiple notebooks in parallel. Return {activity_name: {exitVal: ...}}."""

    @abstractmethod
    def delete_path(self, path: str) -> None:
        """Delete a filesystem path (best-effort; ignore if not found)."""

    @abstractmethod
    def get_current_notebook_name(self) -> Optional[str]:
        """Return the name of the currently executing notebook, or None."""

    def notebook_exit(self, value: str) -> None:
        """Signal notebook completion with the given exit value string.

        Default implementation is a no-op. Override on Fabric
        (``notebookutils.notebook.exit``) and Databricks
        (``dbutils.notebook.exit``).

        Args:
            value: Exit value string (typically ``ExecutionResult.to_json()``).
        """

    def get_log_persistence_adapter(self) -> Optional[Any]:
        """Return a log persistence adapter appropriate for this platform.

        Used by ``OrchestratorLogger.from_logging_context`` to wire up the
        correct log persistence backend without platform-specific code in core.

        Returns:
            A log persistence adapter instance, or ``None`` when no persistence
            is desired (local/test mode). Default implementation returns ``None``.
        """
        return None

    def read_delta(self, spark: "SparkSession", identifier: str) -> "DataFrame":
        """Read a Delta table from an absolute path or Unity Catalog name.

        Routes to ``spark.table()`` for UC names and ``spark.read.format('delta').load()``
        for filesystem paths. Default implementation works on Fabric and Databricks.
        """
        if _is_uc_name(identifier):
            return spark.table(identifier)
        return spark.read.format("delta").load(identifier)

    def write_delta_overwrite(
        self,
        df: "DataFrame",
        identifier: str,
        overwrite_schema: bool = False,
    ) -> None:
        """Write *df* to a Delta location in overwrite mode.

        Routes to ``.saveAsTable()`` for UC names and ``.save()`` for filesystem paths.
        When *overwrite_schema* is True, adds ``.option('overwriteSchema', 'true')``.
        """
        writer = df.write.format("delta").mode("overwrite")
        if overwrite_schema:
            writer = writer.option("overwriteSchema", "true")
        if _is_uc_name(identifier):
            writer.saveAsTable(identifier)
        else:
            writer.save(identifier)

    def delta_table_exists(self, spark: "SparkSession", identifier: str) -> bool:
        """Return True if a Delta table exists at *identifier*.

        Uses ``spark.catalog.tableExists()`` for UC names and
        ``DeltaTable.isDeltaTable()`` for filesystem paths. Never raises.
        """
        try:
            if _is_uc_name(identifier):
                return spark.catalog.tableExists(identifier)
            return DeltaTable.isDeltaTable(spark, identifier)
        except Exception:
            return False

    def resolve_delta_table(self, spark: "SparkSession", identifier: str) -> "Any":
        """Return a ``DeltaTable`` instance for *identifier*."""
        if DeltaTable is None:
            raise RuntimeError(
                "delta-spark is not installed. Install it to use resolve_delta_table."
            )
        if _is_uc_name(identifier):
            return DeltaTable.forName(spark, identifier)
        return DeltaTable.forPath(spark, identifier)


class MockPlatformAdapter(PlatformAdapter):
    """In-process mock adapter for unit testing — no platform runtime required.

    Records all calls for assertion in tests. Returns configurable results per
    notebook name; falls back to a default success payload for unregistered names.

    Args:
        notebook_results: Maps notebook name → ``ExecutionResult.to_json()`` string.
            Unregistered names receive the default success payload.
        current_nb_name: Value returned by ``get_current_notebook_name()``.
        raise_on_delete: When True, ``delete_path`` raises ``FileNotFoundError``.

    Example::

        from spark_quick_start.adapters.platform_adapter import MockPlatformAdapter
        from spark_quick_start.orchestration.models import ExecutionResult, ExecutionMetrics
        from dataclasses import asdict

        adapter = MockPlatformAdapter(
            notebook_results={
                "NB_Stage_Person": ExecutionResult(
                    status="success", has_error=False,
                    metrics=asdict(ExecutionMetrics(source_count=5, target_count=5))
                ).to_json()
            }
        )
        # After execution:
        assert adapter.run_calls[0][0] == "NB_Stage_Person"
    """

    def __init__(
        self,
        notebook_results: Optional[Dict[str, str]] = None,
        current_nb_name: Optional[str] = "TestNotebook",
        raise_on_delete: bool = False,
        delta_read_result: Optional[Any] = None,
        existing_tables: Optional[set] = None,
    ) -> None:
        self._results: Dict[str, str] = notebook_results or {}
        self._current_nb_name = current_nb_name
        self._raise_on_delete = raise_on_delete
        self._delta_read_result = delta_read_result
        self._existing_tables: set = existing_tables or set()
        self.run_calls: List[Tuple[str, int, Dict]] = []
        self.deleted_paths: List[str] = []
        self.read_delta_calls: List[str] = []
        self.write_delta_overwrite_calls: List[Tuple[str, bool]] = []
        self.delta_table_exists_calls: List[str] = []
        self.resolve_delta_table_calls: List[str] = []

    def _default_success(self) -> str:
        # Import here to avoid a circular dependency at module load time.
        # MockPlatformAdapter lives in adapters/; models lives in orchestration/.
        # The lazy import is intentional and documented.
        from spark_quick_start.orchestration.models import ExecutionMetrics, ExecutionResult
        return ExecutionResult(
            status="success",
            has_error=False,
            metrics=asdict(ExecutionMetrics(source_count=10, target_count=10, duration_seconds=0.1)),
        ).to_json()

    def run_notebook(self, name: str, timeout: int, args: Dict[str, Any]) -> str:
        self.run_calls.append((name, timeout, args))
        return self._results.get(name, self._default_success())

    def run_notebooks_parallel(self, dag: Dict[str, Any]) -> Dict[str, Any]:
        results = {}
        for act in dag.get("activities", []):
            exit_val = self.run_notebook(
                act["path"],
                act.get("timeoutPerCellInSeconds", 90),
                act.get("args", {}),
            )
            results[act["name"]] = {"exitVal": exit_val}
        return results

    def delete_path(self, path: str) -> None:
        if self._raise_on_delete:
            raise FileNotFoundError(f"Path not found: {path}")
        self.deleted_paths.append(path)

    def get_current_notebook_name(self) -> Optional[str]:
        return self._current_nb_name

    def read_delta(self, spark: "SparkSession", identifier: str) -> "Any":
        from unittest.mock import MagicMock  # deferred — test-only dependency
        self.read_delta_calls.append(identifier)
        if self._delta_read_result is not None:
            return self._delta_read_result
        return MagicMock()

    def write_delta_overwrite(
        self,
        df: "Any",
        identifier: str,
        overwrite_schema: bool = False,
    ) -> None:
        self.write_delta_overwrite_calls.append((identifier, overwrite_schema))

    def delta_table_exists(self, spark: "SparkSession", identifier: str) -> bool:
        self.delta_table_exists_calls.append(identifier)
        return identifier in self._existing_tables

    def resolve_delta_table(self, spark: "SparkSession", identifier: str) -> "Any":
        from unittest.mock import MagicMock  # deferred — test-only dependency
        self.resolve_delta_table_calls.append(identifier)
        return MagicMock()
