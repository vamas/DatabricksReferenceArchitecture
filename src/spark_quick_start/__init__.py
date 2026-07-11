"""
spark_quick_start — Microsoft Fabric & Databricks data engineering utilities.

**Orchestration v2 packages (new):**

    from spark_quick_start.orchestration import LoadOrchestrator, ExecutionResult
    from spark_quick_start.orchestration import ColumnNamingPolicy
    from spark_quick_start.adapters import PlatformAdapter, MockPlatformAdapter
    from spark_quick_start.adapters import FabricAdapter, DatabricksAdapter, LocalAdapter
    from spark_quick_start.logger import OrchestratorLogger

**Stable domain modules:**

    from spark_quick_start.fabric_dqf import build_dataframe, DQFSpec
    from spark_quick_start.spark_logging import init_logs, get_logger, finalize_logs

"""
try:
    from spark_quick_start.orchestration import ColumnNamingPolicy
except Exception:  # pragma: no cover - keep package import lightweight for tooling/tests
    ColumnNamingPolicy = None

__version__ = "0.1.0"
__author__ = "Val M"
