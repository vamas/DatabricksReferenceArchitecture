"""Microsoft Fabric platform adapter.

Contains: FabricAdapter — implements PlatformAdapter using notebookutils (lazy import).
Does NOT contain: orchestration logic, Spark logic, or any non-Fabric platform code.
"""
from __future__ import annotations

from typing import Any, Dict, Optional

from spark_quick_start.adapters.platform_adapter import PlatformAdapter


class FabricAdapter(PlatformAdapter):
    """Microsoft Fabric adapter — delegates to notebookutils (lazy import)."""

    def run_notebook(self, name: str, timeout: int, args: Dict[str, Any]) -> str:
        import notebookutils  # type: ignore
        return notebookutils.notebook.run(name, timeout, args)

    def run_notebooks_parallel(self, dag: Dict[str, Any]) -> Dict[str, Any]:
        import notebookutils  # type: ignore
        return notebookutils.notebook.runMultiple(dag, {"displayDAGViaGraphviz": False})

    def delete_path(self, path: str) -> None:
        import notebookutils  # type: ignore
        notebookutils.fs.rm(path, recurse=True)

    def get_current_notebook_name(self) -> Optional[str]:
        try:
            import notebookutils  # type: ignore
            return notebookutils.runtime.context.get("currentNotebookName")
        except Exception:
            return None

    def notebook_exit(self, value: str) -> None:
        """Call notebookutils.notebook.exit with the given value."""
        import notebookutils  # type: ignore
        notebookutils.notebook.exit(value)

    def get_log_persistence_adapter(self) -> Any:
        """Return FabricPersistenceAdapter for OneLake log file writes.

        Uses ``mssparkutils.fs.put`` to persist log JSON to the path
        supplied in ``logging_context.log_file_dir``.
        """
        from spark_quick_start.spark_logging import FabricPersistenceAdapter  # type: ignore
        return FabricPersistenceAdapter()
