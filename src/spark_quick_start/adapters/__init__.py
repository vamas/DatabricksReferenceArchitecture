"""Platform adapters for the spark_quick_start orchestration layer.

Import from here for a stable, platform-agnostic entry point::

    from spark_quick_start.adapters import (
        PlatformAdapter, MockPlatformAdapter,
        FabricAdapter, DatabricksAdapter, LocalAdapter,
    )
"""
from spark_quick_start.adapters.platform_adapter import MockPlatformAdapter, PlatformAdapter
from spark_quick_start.adapters.local_adapter import LocalAdapter

# Concrete platform adapters imported eagerly — this __init__ is only loaded
# when a caller explicitly imports from adapters/.
from spark_quick_start.adapters.databricks_adapter import DatabricksAdapter
from spark_quick_start.adapters.fabric_adapter import FabricAdapter

__all__ = [
    "PlatformAdapter",
    "MockPlatformAdapter",
    "LocalAdapter",
    "DatabricksAdapter",
    "FabricAdapter",
]
