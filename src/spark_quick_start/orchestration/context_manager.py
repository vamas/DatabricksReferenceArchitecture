"""
context_manager.py — LoadContextManager and parse_context.

Contains: LoadContextManager (unified parser for all five context categories),
    parse_context (raw JSON → 6-tuple for staging notebooks).
Does NOT contain: PySpark logic, platform-specific code, Delta operations,
    or any import from spark_load_orchestration.

Usage::

    from spark_quick_start.orchestration.context_manager import LoadContextManager

    ctx = LoadContextManager(load_context_json)
    ctx.parse(data_storage_path, data_eng_path)
    ctx.validate_all()
"""
from __future__ import annotations

import json
import logging
import uuid
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple

if TYPE_CHECKING:
    from spark_quick_start.adapters.platform_adapter import PlatformAdapter

from spark_quick_start.orchestration.models import (
    Constants,
    GlobalContext,
    LoggingContext,
    RuntimeContext,
    SCDContext,
    StagingContext,
)

__all__ = ["LoadContextManager", "parse_context"]


# ============================================================================
# LOAD CONTEXT MANAGER
# ============================================================================

class LoadContextManager:
    """Unified manager for all five context categories with placeholder resolution."""

    def __init__(self, load_context_json: str) -> None:
        self.raw_json = load_context_json
        self.global_ctx: Optional[GlobalContext] = None
        self.staging_ctx: Optional[StagingContext] = None
        self.scd_ctx: Optional[SCDContext] = None
        self.runtime_ctx: Optional[RuntimeContext] = None
        self.logging_ctx: Optional[LoggingContext] = None
        self.dqf: Dict[str, Any] = {}
        self._parsed = False

    def parse(self, data_storage_path: str, data_eng_path: str) -> "LoadContextManager":
        """Parse JSON, replacing ``{DataStorageLakehouse}`` and ``{DataEngineeringLakehouse}``."""
        processed = (
            self.raw_json
            .replace("{DataStorageLakehouse}", data_storage_path)
            .replace("{DataEngineeringLakehouse}", data_eng_path)
        )
        data = json.loads(processed)

        self.global_ctx = GlobalContext(data.get("global_context", {}))
        self.staging_ctx = StagingContext(data.get("staging_context", {}))
        self.scd_ctx = SCDContext(data.get("scd_context", {}))
        self.runtime_ctx = RuntimeContext(data.get("runtime_context", {}))
        self.logging_ctx = LoggingContext(data.get("logging_context", {}))

        dqf_raw = data.get("dqf_context")

        if dqf_raw is not None:
            if not isinstance(dqf_raw, dict):
                raise ValueError(
                    f"dqf_context must be a JSON object (dict), got {type(dqf_raw).__name__}"
                )
            self.dqf = dqf_raw

        # Resolved paths are injected as custom params for downstream notebooks
        self.global_ctx.custom_params["data_storage_lakehouse_path"] = data_storage_path
        self.global_ctx.custom_params["data_engineering_lakehouse_path"] = data_eng_path

        self._parsed = True
        return self

    def validate_all(self) -> None:
        """Validate all context categories. Raises ValueError on the first failure."""
        if not self._parsed:
            raise ValueError("Load context must be parsed before validation")
        self.global_ctx.validate()
        self.staging_ctx.validate(dqf=self.dqf)
        if not self.staging_ctx.stages and self.dqf:
            logging.getLogger(__name__).info(
                "DQF-only pipeline detected — no staging phases, dqf_context is present."
            )
        self.runtime_ctx.validate()
        self.logging_ctx.validate()

    def build_staging_phase_context(self, stage_index: int, staging_nb_name: str) -> Dict[str, Any]:
        """Return the complete context dict for one staging phase notebook."""
        if not self._parsed:
            raise ValueError("Load context must be parsed before building staging phase context")
        if stage_index >= len(self.staging_ctx.stages):
            raise ValueError(f"Invalid stage index: {stage_index}")

        stage = self.staging_ctx.stages[stage_index]
        return {
            "global_context": {
                "catalog": self.global_ctx.catalog,
                "source_system": self.global_ctx.source_system,
                "staging_table_path": f"{self.global_ctx.staging_table_path}__{staging_nb_name}",
                **self.global_ctx.custom_params,
            },
            "staging_context": stage.get("staging_context", {}),
            "runtime_context": {
                "correlation_id": self.runtime_ctx.correlation_id,
                "pipeline_name": self.runtime_ctx.pipeline_name,
                "application_name": self.runtime_ctx.application_name,
                "serverless": self.runtime_ctx.serverless,
            },
            "scd_context": {
                "business_key_column": self.scd_ctx.business_key_column,
                "source_system_column": self.scd_ctx.source_system_column,
                "deleted_flag_column": self.scd_ctx.deleted_flag_column,
                "current_flag_column": self.scd_ctx.current_flag_column,
                "correlation_id_column": self.scd_ctx.correlation_id_column,
            },
            "logging_context": {
                "logging_level": self.logging_ctx.logging_level,
                "log_file_name": self.logging_ctx.log_file_name,
                **({"log_file_dir": self.logging_ctx.log_file_dir} if self.logging_ctx.log_file_dir else {}),
            },
        }


# ============================================================================
# CONTEXT PARSING  (used by staging notebooks)
# ============================================================================

def parse_context(
    stage_context_str: str,
    adapter: Optional["PlatformAdapter"] = None,
) -> Tuple[Dict[str, Any], Dict[str, Any], Dict[str, Any], Dict[str, Any], str, Optional[str]]:
    """Parse and validate the staging-phase context JSON string.

    Returns:
        (global_context, staging_context, logging_context, runtime_context,
         correlation_id, current_nb_name)

    Raises:
        ValueError: if any of the four required top-level keys are missing.
    """
    current_nb_name = adapter.get_current_notebook_name() if adapter else None

    ctx = json.loads(stage_context_str)
    required = ["global_context", "staging_context", "logging_context", "runtime_context"]
    missing = [k for k in required if k not in ctx]
    if missing:
        raise ValueError(f"Missing required context keys: {missing}")

    runtime_ctx = ctx["runtime_context"]
    correlation_id = runtime_ctx.get("correlation_id") or str(uuid.uuid4())

    return (
        ctx["global_context"],
        ctx["staging_context"],
        ctx["logging_context"],
        runtime_ctx,
        correlation_id,
        current_nb_name,
    )
