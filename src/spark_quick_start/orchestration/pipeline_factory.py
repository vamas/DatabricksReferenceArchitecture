"""
pipeline_factory.py — Pre-built LoadOrchestrator pipeline configurations.

Provides default_pipeline() and append_pipeline() as convenience factories
that mirror the legacy hardcoded paths using the new transformer architecture.
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Optional

if TYPE_CHECKING:
    from pyspark.sql import SparkSession
    from spark_quick_start.adapters.platform_adapter import PlatformAdapter
    from spark_quick_start.logger import OrchestratorLogger
    from spark_quick_start.orchestration.orchestrator import LoadOrchestrator


def default_pipeline(
    load_context_json: str,
    spark: "SparkSession",
    *,
    adapter: "Optional[PlatformAdapter]" = None,
    platform: str = "fabric",
    data_storage_path: str = "",
    data_eng_path: str = "",
    logger: "Optional[OrchestratorLogger]" = None,
) -> "LoadOrchestrator":
    """Return a LoadOrchestrator pre-configured with the standard merge pipeline.

    Registers the 4-step pipeline:
    StagingTransformer → TargetTableTransformer → ChangeDetectorTransformer → NativeSCDMergeTransformer

    This is equivalent to the legacy Branch A + SCD merge path. All keyword
    arguments are forwarded to LoadOrchestrator.__init__ unchanged.

    Args:
        load_context_json: JSON string with all context categories.
        spark: Active SparkSession.
        adapter: Platform adapter (takes priority over platform string).
        platform: "fabric", "databricks", or "local" when adapter is None.
        data_storage_path: Resolved {DataStorageLakehouse} placeholder value.
        data_eng_path: Resolved {DataEngineeringLakehouse} placeholder value.
        logger: Pre-constructed OrchestratorLogger for testing.

    Returns:
        LoadOrchestrator with 4-step merge pipeline registered.
    """
    from spark_quick_start.orchestration.orchestrator import LoadOrchestrator
    from spark_quick_start.orchestration.transformers import (
        StagingTransformer,
        TargetTableTransformer,
        ChangeDetectorTransformer,
        NativeSCDMergeTransformer,
    )

    return (
        LoadOrchestrator(
            load_context_json=load_context_json,
            spark=spark,
            adapter=adapter,
            platform=platform,
            data_storage_path=data_storage_path,
            data_eng_path=data_eng_path,
            logger=logger,
        )
        .add(StagingTransformer())
        .add(TargetTableTransformer())
        .add(ChangeDetectorTransformer())
        .add(NativeSCDMergeTransformer())
    )


def append_pipeline(
    load_context_json: str,
    spark: "SparkSession",
    *,
    adapter: "Optional[PlatformAdapter]" = None,
    platform: str = "fabric",
    data_storage_path: str = "",
    data_eng_path: str = "",
    logger: "Optional[OrchestratorLogger]" = None,
) -> "LoadOrchestrator":
    """Return a LoadOrchestrator pre-configured with the append-only pipeline.

    Registers the 4-step pipeline:
    StagingTransformer → TargetTableTransformer → ChangeDetectorTransformer → NativeSCDAppendTransformer

    Equivalent to the legacy Branch A + SCD append path (runtime_ctx.scd_append_only=True).

    Args:
        load_context_json: JSON string with all context categories.
        spark: Active SparkSession.
        adapter: Platform adapter (takes priority over platform string).
        platform: "fabric", "databricks", or "local" when adapter is None.
        data_storage_path: Resolved {DataStorageLakehouse} placeholder value.
        data_eng_path: Resolved {DataEngineeringLakehouse} placeholder value.
        logger: Pre-constructed OrchestratorLogger for testing.

    Returns:
        LoadOrchestrator with 4-step append pipeline registered.
    """
    from spark_quick_start.orchestration.orchestrator import LoadOrchestrator
    from spark_quick_start.orchestration.transformers import (
        StagingTransformer,
        TargetTableTransformer,
        ChangeDetectorTransformer,
        NativeSCDAppendTransformer,
    )

    return (
        LoadOrchestrator(
            load_context_json=load_context_json,
            spark=spark,
            adapter=adapter,
            platform=platform,
            data_storage_path=data_storage_path,
            data_eng_path=data_eng_path,
            logger=logger,
        )
        .add(StagingTransformer())
        .add(TargetTableTransformer())
        .add(ChangeDetectorTransformer())
        .add(NativeSCDAppendTransformer())
    )
