"""
orchestrator.py — LoadOrchestrator entry point.

Contains: LoadOrchestrator class only.
Does NOT contain: platform-specific imports, Spark logic, SCD logic,
    logging session management, or any import from spark_load_orchestration.

Usage (Fabric notebook)::

    from spark_quick_start.orchestration import LoadOrchestrator

    result = LoadOrchestrator(
        load_context_json=load_context,
        spark=spark,
        platform="fabric",
        data_storage_path=mssparkutils.lakehouse.get("DataStorage").abfsPath,
        data_eng_path=mssparkutils.lakehouse.get("DataEngineering").abfsPath,
    ).run()
    mssparkutils.notebook.exit(result.to_json())

Usage (Databricks job)::

    result = LoadOrchestrator(
        load_context_json=load_context,
        spark=spark,
        platform="databricks",
        data_storage_path=storage_path,
        data_eng_path=eng_path,
    ).run()

Usage (local / testing)::

    from spark_quick_start.adapters import LocalAdapter
    adapter = LocalAdapter(notebook_registry={"NB_Stage": my_fn})
    result = LoadOrchestrator(
        load_context_json=ctx,
        spark=spark,
        adapter=adapter,
        data_storage_path="/tmp/storage",
        data_eng_path="/tmp/eng",
    ).run()
    assert result.status == "success"
"""
from __future__ import annotations

import importlib
import traceback
import uuid
from dataclasses import asdict
from datetime import datetime, timezone
from typing import Any, Optional

from pyspark.sql import SparkSession

from spark_quick_start.adapters.platform_adapter import PlatformAdapter
from spark_quick_start.logger import OrchestratorLogger
from spark_quick_start.orchestration.context_manager import LoadContextManager
from spark_quick_start.orchestration.models import ExecutionMetrics, ExecutionResult

# Maps platform string → dotted class path for lazy adapter resolution.
_PLATFORM_MAP = {
    "fabric": "spark_quick_start.adapters.fabric_adapter.FabricAdapter",
    "databricks": "spark_quick_start.adapters.databricks_adapter.DatabricksAdapter",
    "local": "spark_quick_start.adapters.local_adapter.LocalAdapter",
}


class LoadOrchestrator:
    """Entry point for a single entity load run.

    Instantiated by the Main Load Notebook. Wires up LoadContextManager,
    OrchestratorLogger, NotebookExecutor, and the appropriate PlatformAdapter.
    Exposes a single run() method that executes the complete staging + SCD
    merge pipeline and returns an ExecutionResult.

    The orchestrator never imports notebookutils, mssparkutils, or dbutils
    directly. All platform-specific behaviour is delegated to PlatformAdapter.

    Args:
        load_context_json: JSON string containing all five context categories
            (global_context, staging_context, scd_context, runtime_context,
            logging_context). Optionally also dqf_context.
        spark: Active SparkSession for Delta I/O.
        adapter: Platform adapter. When None, resolved from ``platform``.
            Explicit injection takes priority.
        platform: String code for adapter resolution when adapter is None.
            Accepted values: "fabric", "databricks", "local".
            Ignored when adapter is provided.
        data_storage_path: Resolved value for {DataStorageLakehouse}.
            Pass "" when no placeholder is used.
        data_eng_path: Resolved value for {DataEngineeringLakehouse}.
            Pass "" when no placeholder is used.
        logger: Pre-constructed OrchestratorLogger. When None, built from
            logging_context inside the JSON. Explicit injection is for testing.
    """

    def __init__(
        self,
        load_context_json: str,
        spark: SparkSession,
        *,
        adapter: Optional[PlatformAdapter] = None,
        platform: str = "fabric",
        data_storage_path: str = "",
        data_eng_path: str = "",
        logger: Optional[OrchestratorLogger] = None,
    ) -> None:
        self._load_context_json = load_context_json
        self._spark = spark
        self._adapter = adapter if adapter is not None else self._resolve_adapter(platform)
        self._data_storage_path = data_storage_path
        self._data_eng_path = data_eng_path
        self._injected_logger = logger
        self._transformers: "list[Any]" = []

    # ── Public API ────────────────────────────────────────────────────────────

    def add(self, transformer: "Any") -> "LoadOrchestrator":
        """Add a transformer to the pipeline. Returns self for chaining.

        The first transformer must be a SourceTransformer.
        Subsequent entries must be ProcessTransformer instances or plain
        callables with signature (DataFrame, LoadContext) -> DataFrame.
        spark and adapter are injected into base-class transformers at
        .run() time — not at .add() time.
        """
        self._transformers.append(transformer)
        return self

    def add_if(
        self,
        predicate: "Any",
        transformer: "Any",
        label: "str | None" = None,
    ) -> "LoadOrchestrator":
        """Add a transformer that only runs when predicate is True.

        Equivalent to .add(ConditionalTransformer(predicate, transformer, label)).
        When the predicate is False the step is skipped and a DEBUG log entry
        is emitted using label (or the inner transformer's class name).

        Args:
            predicate: A plain bool or Callable[[LoadContext], bool].
                Evaluated at run() time after LoadContext is resolved.
            transformer: The ProcessTransformer to conditionally apply.
            label: Optional human-readable name shown in logs and __repr__.

        Returns:
            self, for chaining.
        """
        from spark_quick_start.orchestration.transformers.conditional import ConditionalTransformer
        return self.add(ConditionalTransformer(predicate, transformer, label=label))

    def set_source(
        self,
        predicate: "Any",
        source_if_true: "Any",
        source_if_false: "Any",
        label: "str | None" = None,
    ) -> "LoadOrchestrator":
        """Set the pipeline source, choosing between two SourceTransformers at runtime.

        Equivalent to .add(ConditionalSourceTransformer(predicate, source_if_true,
        source_if_false, label)). Must be the first call in the chain.

        Args:
            predicate: A plain bool or Callable[[LoadContext], bool].
            source_if_true: SourceTransformer used when predicate is True.
            source_if_false: SourceTransformer used when predicate is False.
            label: Optional name for log messages.

        Example::

            .set_source(
                lambda ctx: bool(ctx.staging_ctx.stages),
                StagingTransformer(),
                DQFTransformer(),
            )
        """
        from spark_quick_start.orchestration.transformers.conditional_source import (
            ConditionalSourceTransformer,
        )
        return self.add(ConditionalSourceTransformer(predicate, source_if_true, source_if_false, label=label))

    def run(self) -> ExecutionResult:
        """Execute the complete entity load pipeline.

        Steps:
        1. Parse and validate all five context categories.
        2. Initialize OrchestratorLogger (unless pre-injected).
        3. Log Spark runtime configuration (pre-staging).
        4. Execute the registered transformer chain (_run_pipeline).
        5. Harvest SCD merge statistics from the SCD transformer instance.
        6. Log Spark runtime configuration (post-merge).
        7. Finalize and persist logs.
        8. Return ExecutionResult.

        Raises ValueError if no transformers are registered.
        On any unhandled exception: captures traceback, finalizes logs with
        success=False, and returns ExecutionResult(status="error").
        Does not re-raise.

        Returns:
            ExecutionResult with status, metrics (including hwm_value_before /
            hwm_value_after), logs JSON, and correlation_id.
        """
        start_dt = datetime.now(timezone.utc)
        metrics = ExecutionMetrics(start_time=start_dt.isoformat())
        correlation_id = str(uuid.uuid4())
        logger: OrchestratorLogger = self._injected_logger or OrchestratorLogger()

        _success = False
        _error_details: Optional[dict] = None
        _early_exit = False
        _early_exit_reason = ""
        logs_json = ""

        try:
            # ── 1. Parse and validate ────────────────────────────────────────
            ctx = LoadContextManager(self._load_context_json)
            ctx.parse(self._data_storage_path, self._data_eng_path)
            ctx.validate_all()

            correlation_id = ctx.runtime_ctx.correlation_id or correlation_id

            # ── 2. Initialize logger ─────────────────────────────────────────
            if self._injected_logger is None:
                logger = OrchestratorLogger.from_logging_context(
                    ctx.logging_ctx, correlation_id, self._adapter
                )

            logger.info(
                f"LoadOrchestrator.run() started | entity={ctx.global_ctx.entity_name}"
                f" | correlation_id={correlation_id}"
            )

            # ── 3. Pre-staging runtime log ───────────────────────────────────
            from spark_quick_start.orchestration.load_pipeline import log_runtime
            log_runtime(self._spark, "pre-staging", logger)

            # ── 4–11. Transformer pipeline + SCD metrics ─────────────────────
            hwm_before: Optional[str] = None
            hwm_after: Optional[str] = None
            inserted = 0
            updated = 0

            if not self._transformers:
                raise ValueError(
                    "LoadOrchestrator.run(): no transformers registered. "
                    "Call .add() with a SourceTransformer before .run()."
                )

            _pipeline_state = self._run_pipeline(ctx, logger)

            if _pipeline_state.halted:
                _early_exit = True
                _early_exit_reason = _pipeline_state.halt_reason
                logger.info(f"Pipeline halted early: {_early_exit_reason}")

            from spark_quick_start.orchestration.transformers.native_scd import (
                NativeSCDMergeTransformer, NativeSCDAppendTransformer,
            )
            from spark_quick_start.orchestration.transformers.protocols import HWMProvider
            from spark_quick_start.orchestration.transformers.conditional import (
                ConditionalTransformer,
            )

            def _unwrap(t: "Any") -> "Any":
                return t._transformer if isinstance(t, ConditionalTransformer) else t

            scd_tx = next(
                (_unwrap(t) for t in self._transformers
                 if isinstance(_unwrap(t), (NativeSCDMergeTransformer, NativeSCDAppendTransformer))),
                None,
            )
            if scd_tx is not None:
                inserted = scd_tx.inserted
                updated = getattr(scd_tx, 'updated', 0)

            hwm_tx = next(
                (_unwrap(t) for t in self._transformers
                 if isinstance(_unwrap(t), HWMProvider) and _unwrap(t).hwm_after is not None),
                None,
            )
            hwm_before = hwm_tx.hwm_before if hwm_tx else None
            hwm_after = hwm_tx.hwm_after if hwm_tx else None

            if hwm_tx is None:
                # No provider ran (early exit or first load) — read current HWM directly.
                # hwm_before == hwm_after because nothing changed.
                from spark_quick_start.orchestration.transformers._pipeline import (
                    get_high_watermark,
                )
                target_path = ctx.global_ctx.target_table_path
                if self._adapter.delta_table_exists(self._spark, target_path):
                    try:
                        current_hwm = get_high_watermark(self._spark, target_path, self._adapter)
                        hwm_before = current_hwm
                        hwm_after = current_hwm
                    except Exception:
                        pass

            # ── 12. Post-merge runtime log ───────────────────────────────────
            log_runtime(self._spark, "post-merge", logger)

            # ── 13. Finalise metrics ─────────────────────────────────────────
            end_dt = datetime.now(timezone.utc)
            metrics.end_time = end_dt.isoformat()
            metrics.duration_seconds = (end_dt - start_dt).total_seconds()
            metrics.inserted_count = inserted
            metrics.updated_count = updated
            metrics.hwm_value_before = hwm_before
            metrics.hwm_value_after = hwm_after

            logger.info(
                f"LoadOrchestrator.run() complete"
                f" | hwm_before={hwm_before} | hwm_after={hwm_after}"
                f" | duration={metrics.duration_seconds:.2f}s"
            )
            _success = True

        except Exception as exc:
            tb = traceback.format_exc()
            try:
                logger.error(
                    f"LoadOrchestrator.run() failed: {type(exc).__name__} — {exc}\n{tb}"
                )
            except Exception:
                pass
            end_dt = datetime.now(timezone.utc)
            metrics.end_time = end_dt.isoformat()
            metrics.duration_seconds = (end_dt - start_dt).total_seconds()
            _error_details = {
                "error_type": type(exc).__name__,
                "error_message": str(exc),
                "traceback": tb,
            }

        finally:
            # Always finalize logs — exactly once, regardless of success or failure.
            # Mirrors the legacy notebook pattern: finalize_logs(success=_success)
            # called in the finally block so logs are never lost.
            try:
                logs_json = logger.finalize(success=_success)
            except Exception:
                logs_json = ""

        if _success:
            return ExecutionResult(
                status="success",
                has_error=False,
                metrics=asdict(metrics),
                logs=logs_json,
                correlation_id=correlation_id,
                early_exit=_early_exit,
                early_exit_reason=_early_exit_reason,
            )
        return ExecutionResult(
            status="error",
            has_error=True,
            error_details=_error_details,
            metrics=asdict(metrics),
            logs=logs_json,
            correlation_id=correlation_id,
        )

    # ── Private helpers ───────────────────────────────────────────────────────

    def _run_pipeline(self, ctx, logger) -> "PipelineState":
        """Execute the transformer list and return the final PipelineState.

        Validates pipeline structure, wires spark/adapter/logger into base-class
        transformers, calls produce() on the source, then chains all
        process transformers in order. Plain callables with signature
        (DataFrame, LoadContext) -> DataFrame are shimmed automatically.
        Raises ValueError on structural errors; other exceptions propagate
        to run() which wraps them.
        """
        from spark_quick_start.orchestration.transformers.base import (
            LoadContext,
            SourceTransformer,
            ProcessTransformer,
        )
        from spark_quick_start.orchestration.transformers.state import PipelineState

        if not self._transformers:
            raise ValueError("_run_pipeline called with empty transformer list.")

        source = self._transformers[0]
        if not isinstance(source, SourceTransformer):
            raise ValueError(
                "LoadOrchestrator: first transformer must be a SourceTransformer, "
                f"got {type(source).__name__}. Add a StagingTransformer or "
                "DQFTransformer as the first .add() call."
            )

        for i, t in enumerate(self._transformers[1:], start=1):
            if isinstance(t, SourceTransformer):
                raise ValueError(
                    f"LoadOrchestrator: SourceTransformer found at position {i} "
                    "(only position 0 is valid for source transformers)."
                )

        load_ctx = LoadContext(
            global_ctx=ctx.global_ctx,
            staging_ctx=ctx.staging_ctx,
            scd_ctx=ctx.scd_ctx,
            runtime_ctx=ctx.runtime_ctx,
            logging_ctx=ctx.logging_ctx,
        )

        for t in self._transformers:
            if isinstance(t, (SourceTransformer, ProcessTransformer)):
                t._spark = self._spark
                t._adapter = self._adapter
                t._logger = logger
                if hasattr(t, '_ctx_manager'):
                    t._ctx_manager = ctx

        state = source.produce(load_ctx)

        for t in self._transformers[1:]:
            if isinstance(t, ProcessTransformer):
                state = t(state, load_ctx)
            else:
                # Plain callable shim: (DataFrame, LoadContext) -> DataFrame
                if not callable(t):
                    raise TypeError(
                        f"LoadOrchestrator: transformer at position "
                        f"{self._transformers.index(t)} is neither a "
                        f"ProcessTransformer nor a callable, got {type(t).__name__}."
                    )
                state = state.with_df(t(state.df, load_ctx))

        return state

    @staticmethod
    def _resolve_adapter(platform: str) -> PlatformAdapter:
        """Resolve a PlatformAdapter from a platform string via lazy import.

        Args:
            platform: One of "fabric", "databricks", "local".

        Returns:
            Instantiated PlatformAdapter for the given platform.

        Raises:
            ValueError: If platform string is not recognised.
        """
        dotted = _PLATFORM_MAP.get(platform.lower())
        if dotted is None:
            raise ValueError(
                f"LoadOrchestrator: unknown platform {platform!r}. "
                f"Valid values: {sorted(_PLATFORM_MAP.keys())}"
            )
        module_path, class_name = dotted.rsplit(".", 1)
        mod = importlib.import_module(module_path)
        return getattr(mod, class_name)()


__all__ = ["LoadOrchestrator"]
