"""
models.py — Pure data types for the orchestration layer.

Contains: Constants, ErrorDetails, ExecutionMetrics, ExecutionResult,
    GlobalContext, StagingContext, SCDContext, RuntimeContext, LoggingContext.
Does NOT contain: PySpark logic, platform-specific code, Delta operations,
    or any import from spark_load_orchestration.

Usage::

    from spark_quick_start.orchestration.models import ExecutionResult, ExecutionMetrics
    from dataclasses import asdict

    result = ExecutionResult(status="success", has_error=False,
                             metrics=asdict(ExecutionMetrics(source_count=10)))
"""
from __future__ import annotations

import json
import uuid
from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Tuple

from spark_quick_start.orchestration.column_policy import ColumnNamingPolicy

if TYPE_CHECKING:
    pass

__all__ = [
    "Constants",
    "ErrorDetails",
    "ExecutionMetrics",
    "ExecutionResult",
    "ExecutionResultEncoder",
    "GlobalContext",
    "StagingContext",
    "SCDContext",
    "RuntimeContext",
    "LoggingContext",
]


# ============================================================================
# CONSTANTS
# ============================================================================

class Constants:
    """Application-wide constants for SCD load processes."""

    DEFAULT_NUM_PARTITIONS: int = 4
    ANSI_ENABLED: bool = False
    PARALLEL_EXECUTION_ENABLED: int = 0
    NOTEBOOK_TIMEOUT_SECONDS: int = 90

    # SCD flag values
    FLAG_CURRENT: str = "Y"
    FLAG_INACTIVE: str = "N"
    FLAG_DELETED: str = "Y"
    FLAG_NOT_DELETED: str = "N"

    # SCD column name defaults
    COL_ROW_KEY: str = "scdRowKey"
    COL_SOURCE_SYSTEM: str = "scdSourceSystem"
    COL_DELETED_FLAG: str = "scdDeletedFlag"
    COL_CURRENT_FLAG: str = "scdCurrentFlag"
    COL_CORRELATION_ID: str = "scdCorrelationId"
    COL_EFFECTIVE_FROM: str = "scdEffectiveFrom"
    COL_EFFECTIVE_TO: str = "scdEffectiveTo"
    COL_VERSION: str = "scdVersion"
    COL_HASH: str = "scdHash"

    DEFAULT_MAX_TIMESTAMP: str = "2999-12-31 23:59:59.999999"
    HASH_SEPARATOR: str = "~"

    # Technical columns injected by the orchestration layer (excluded from schema comparison)
    EXCLUDE_COLUMNS: Tuple[str, ...] = ("NotebookName",)


# ============================================================================
# MODELS
# ============================================================================

@dataclass
class ErrorDetails:
    """Structured error information."""
    error_type: str
    error_message: str
    traceback: Optional[str] = None
    context: Optional[Dict[str, Any]] = None


@dataclass
class ExecutionMetrics:
    """Metrics captured during execution.

    source_count / target_count are set by staging notebooks.
    inserted_count / updated_count are set by load orchestration notebooks after the merge.
    hwm_value_before: max scdEffectiveFrom in the target table captured immediately before
        the SCD merge/append. None if not captured (staging notebooks, or first load before
        the table exists). "" means the table existed but was empty.
    hwm_value_after: max scdEffectiveFrom captured immediately after the merge. None if not
        captured. "" means the table was empty after the merge.
    """
    source_count: int = 0
    target_count: int = 0
    inserted_count: int = 0
    updated_count: int = 0
    duration_seconds: float = 0.0
    start_time: str = ""
    end_time: str = ""
    hwm_value_before: Optional[str] = None
    hwm_value_after: Optional[str] = None


@dataclass
class ExecutionResult:
    """Standardized result returned by staging notebooks via notebook.exit()."""
    status: str          # "success" | "error" | "warning"
    has_error: bool
    error_details: Optional[Dict[str, Any]] = None
    metrics: Optional[Dict[str, Any]] = None
    logs: str = ""
    correlation_id: str = ""
    early_exit: bool = False
    early_exit_reason: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2)

    @classmethod
    def from_json(cls, json_str: str) -> "ExecutionResult":
        data = json.loads(json_str)
        known = {k for k in data if k in cls.__dataclass_fields__}  # type: ignore[attr-defined]
        return cls(**{k: data[k] for k in known})

    def _repr_markdown_(self) -> str:
        """Render a human-friendly Markdown summary for Fabric/Databricks notebooks."""
        status_icon = {"success": "✅", "error": "❌", "warning": "⚠️"}.get(self.status, "ℹ️")
        lines = [
            f"## {status_icon} ExecutionResult — `{self.status}`",
            "",
        ]

        if self.early_exit:
            lines += [f"> **Early exit:** {self.early_exit_reason}", ""]

        if self.error_details:
            lines += [f"> **Error:** {self.error_details}", ""]

        if self.metrics:
            m = self.metrics
            lines += [
                "### Metrics",
                "| metric | value |",
                "| ------ | ----- |",
            ]
            key_order = [
                "source_count", "target_count", "inserted_count", "updated_count",
                "duration_seconds", "start_time", "end_time",
                "hwm_value_before", "hwm_value_after",
            ]
            shown = {k: m[k] for k in key_order if k in m}
            shown.update({k: v for k, v in m.items() if k not in shown})
            for k, v in shown.items():
                lines.append(f"| `{k}` | {v} |")
            lines.append("")

        if self.logs:
            try:
                log_data = json.loads(self.logs)
            except (json.JSONDecodeError, TypeError):
                log_data = None

            if log_data:
                lines += ["### Logs", ""]
                for k in ("run_id", "base_name", "success"):
                    if k in log_data:
                        lines.append(f"- **{k}:** `{log_data[k]}`")
                if "stderr_tail" in log_data:
                    lines += [
                        "",
                        "<details><summary>stderr tail</summary>",
                        "",
                        "```",
                        log_data["stderr_tail"].strip(),
                        "```",
                        "</details>",
                    ]
                if "stdout_tail" in log_data:
                    lines += [
                        "",
                        "<details><summary>stdout tail</summary>",
                        "",
                        "```",
                        log_data["stdout_tail"].strip(),
                        "```",
                        "</details>",
                    ]

        if self.correlation_id:
            lines += ["", f"*correlation_id: `{self.correlation_id}`*"]

        return "\n".join(lines)

    def __repr__(self) -> str:
        m = self.metrics or {}
        early = f", early_exit={self.early_exit_reason!r}" if self.early_exit else ""
        return (
            f"ExecutionResult(status={self.status!r}, "
            f"inserted={m.get('inserted_count', '?')}, "
            f"updated={m.get('updated_count', '?')}, "
            f"source={m.get('source_count', '?')}, "
            f"duration={m.get('duration_seconds', '?')}s"
            f"{early}, "
            f"correlation_id={self.correlation_id!r})"
        )


class ExecutionResultEncoder(json.JSONEncoder):
    """JSON encoder that handles ExecutionResult objects.

    Use when serializing structures that may contain ExecutionResult instances::

        json.dumps(result, cls=ExecutionResultEncoder)
        json.dumps({"result": result, "meta": {...}}, cls=ExecutionResultEncoder)
    """

    def default(self, obj: Any) -> Any:
        if isinstance(obj, ExecutionResult):
            return asdict(obj)
        return super().default(obj)


# ============================================================================
# CONTEXT CLASSES
# ============================================================================

class GlobalContext:
    """Business domain parameters — what entity to load and where.

    Note: ``parallel_execution_enabled`` moved to ``RuntimeContext`` in v0.3.
    Supplying it here raises ``ValueError`` with a migration message.
    """

    _RESERVED: frozenset = frozenset({
        "catalog",
        "entity_name", "source_system", "target_table_path", "staging_table_path",
        "staging_table_schema",
        "load_timestamp", "notebook_timeout_seconds",
    })

    def __init__(self, data: Dict[str, Any]) -> None:
        if "parallel_execution_enabled" in data:
            raise ValueError(
                "GlobalContext: 'parallel_execution_enabled' has moved to runtime_context. "
                "Update your load_context JSON to place this field under 'runtime_context'."
            )
        self.catalog: str = data.get("catalog", "")
        self.entity_name: str = data.get("entity_name", "")
        self.source_system: Optional[str] = data.get("source_system")
        self.target_table_path: Optional[str] = data.get("target_table_path")
        self.staging_table_path: Optional[str] = data.get("staging_table_path")
        self.staging_table_schema: Dict[str, Any] = data.get("staging_table_schema", {})
        self.notebook_timeout_seconds: int = int(
            data.get("notebook_timeout_seconds", Constants.NOTEBOOK_TIMEOUT_SECONDS)
        )
        self.load_timestamp: str = data.get(
            "load_timestamp",
            datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
        )
        # Everything not in _RESERVED is a custom parameter accessible via get_custom_param()
        self.custom_params: Dict[str, Any] = {k: v for k, v in data.items() if k not in self._RESERVED}

    def validate(self) -> None:
        required = {
            "catalog": self.catalog,
            "entity_name": self.entity_name,
            "source_system": self.source_system,
            "target_table_path": self.target_table_path,
            "staging_table_path": self.staging_table_path,
        }
        missing = [k for k, v in required.items() if not v or (isinstance(v, str) and not v.strip())]
        if missing:
            raise ValueError(f"Missing required global_context parameters: {', '.join(missing)}")

    def get_custom_param(self, key: str, default: Any = None) -> Any:
        return self.custom_params.get(key, default)

    def has_custom_param(self, key: str) -> bool:
        return key in self.custom_params


class StagingContext:
    """Multi-phase staging orchestration — list of notebooks to execute."""

    def __init__(self, data: Dict[str, Any]) -> None:
        self.stages: List[Dict[str, Any]] = data.get("stages", [])

    def validate(self, dqf: Optional[Dict[str, Any]] = None) -> None:
        _dqf = dqf or {}
        if not self.stages:
            if not _dqf:
                raise ValueError(
                    "staging_context.stages must contain at least one staging phase. "
                    "If this is a DQF-only pipeline, supply a non-empty dqf_context."
                )
            return
        for idx, stage in enumerate(self.stages):
            if not stage.get("nb_name"):
                raise ValueError(f"staging_context.stages[{idx}] missing required 'nb_name'")
            path_override = stage.get("path")
            if path_override is not None and not str(path_override).strip():
                raise ValueError(
                    f"staging_context.stages[{idx}] 'path' is present but blank. "
                    "Provide a valid path suffix or remove the key entirely."
                )


class SCDContext:
    """SCD column name overrides and load behaviour.

    Meta column names resolve in order: per-column JSON key > ``policy`` > ``ColumnNamingPolicy.default()``.
    Non-naming fields (flags, timestamps, load_type, scd_type) continue to default to ``Constants``.
    """

    def __init__(self, data: Dict[str, Any], policy: ColumnNamingPolicy | None = None) -> None:
        _pol = policy or ColumnNamingPolicy.default()

        bk = data.get("business_key_column", "")
        if not bk or not bk.strip():
            raise ValueError("SCDContext requires 'business_key_column'")
        self.business_key_column: str = bk

        # Meta column names — resolution order: per-column JSON override > policy > default()
        self.row_key_column: str = data.get("row_key_column", _pol.row_key_column)
        self.hash_column: str = data.get("hash_column", _pol.hash_column)
        self.version_column: str = data.get("version_column", _pol.version_column)
        self.effective_from_column: str = data.get("effective_from_column", _pol.effective_from_column)
        self.effective_to_column: str = data.get("effective_to_column", _pol.effective_to_column)
        self.current_flag_column: str = data.get("current_flag_column", _pol.current_flag_column)
        self.deleted_flag_column: str = data.get("deleted_flag_column", _pol.deleted_flag_column)
        self.source_system_column: str = data.get("source_system_column", _pol.source_system_column)
        self.correlation_id_column: str = data.get("correlation_id_column", _pol.correlation_id_column)

        # Non-naming attrs (unchanged)
        self.default_max_timestamp: str = data.get("default_max_timestamp", Constants.DEFAULT_MAX_TIMESTAMP)
        self.current_flag_value: str = data.get("current_flag_value", Constants.FLAG_CURRENT)
        self.inactive_flag_value: str = data.get("inactive_flag_value", Constants.FLAG_INACTIVE)
        self.deleted_flag_value: str = data.get("deleted_flag_value", Constants.FLAG_DELETED)
        self.not_deleted_flag_value: str = data.get("not_deleted_flag_value", Constants.FLAG_NOT_DELETED)
        self.hash_separator: str = data.get("hash_separator", Constants.HASH_SEPARATOR)
        self.load_type: str = data.get("load_type", "Incremental")
        self.scd_type: str = data.get("scd_type", "scd2")
        self.source_system_from_source: bool = bool(data.get("source_system_from_source", False))
        self.source_deleted_flag_column: str | None = data.get("source_deleted_flag_column") or None
        self.exclude_from_hash: list[str] = list(data.get("exclude_from_hash") or [])
        self.scd_row_hashing: bool = bool(data.get("scd_row_hashing", False))


class RuntimeContext:
    """Pipeline execution metadata.

    Execution-concurrency fields: ``parallel_execution_enabled`` (toggle) and
    ``max_parallel_staging`` (degree). Both live here so parallelism behavior
    is configured in one place.
    """

    def __init__(self, data: Dict[str, Any]) -> None:
        self.correlation_id: Optional[str] = data.get("correlation_id")
        self.pipeline_name: Optional[str] = data.get("pipeline_name")
        self.application_name: Optional[str] = data.get("application_name")
        self.num_partitions: Optional[int] = data.get("num_partitions")
        self.max_parallel_staging: Optional[int] = data.get("max_parallel_staging")
        self.scd_append_only: bool = data.get("scd_append_only", False)
        self.serverless: bool = data.get("serverless", False)
        self.parallel_execution_enabled: bool = (
            data.get("parallel_execution_enabled", Constants.PARALLEL_EXECUTION_ENABLED) == 1
        )

    def validate(self) -> None:
        required = {
            "correlation_id": self.correlation_id,
            "pipeline_name": self.pipeline_name,
            "application_name": self.application_name,
        }
        missing = [k for k, v in required.items() if not v or (isinstance(v, str) and not v.strip())]
        if missing:
            raise ValueError(f"Missing required runtime_context parameters: {', '.join(missing)}")


class LoggingContext:
    """Log output configuration.

    Attributes:
        logging_level: Python log level string (e.g. ``"INFO"``).
        log_file_name: Base name for the output log file.
        log_file_dir: Destination directory (OneLake path or local path).
        verbose: When ``True``, all log messages are emitted. When ``False``
            (default), the orchestrator suppresses low-signal diagnostic
            messages and only emits always-on events (pipeline start/end,
            merge stats, errors).
    """

    def __init__(self, data: Dict[str, Any]) -> None:
        self.logging_level: Optional[str] = data.get("logging_level")
        self.log_file_name: Optional[str] = data.get("log_file_name")
        self.log_file_dir: Optional[str] = data.get("log_file_dir")
        self.verbose: bool = bool(data.get("verbose", False))

    def validate(self) -> None:
        required = {
            "logging_level": self.logging_level,
            "log_file_name": self.log_file_name,
            "log_file_dir": self.log_file_dir,
        }
        missing = [k for k, v in required.items() if not v or (isinstance(v, str) and not v.strip())]
        if missing:
            raise ValueError(f"Missing required logging_context parameters: {', '.join(missing)}")
