"""
base.py — Core transformer abstractions for the pipeline architecture.

LoadContext: frozen config envelope passed to every transformer.
_TransformerBase: shared service attributes, _name, and lifecycle hooks.
SourceTransformer: ABC for transformers that produce an initial PipelineState.
ProcessTransformer: ABC for transformers that receive and return a PipelineState.
"""
from __future__ import annotations

import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import TYPE_CHECKING

from pyspark.sql import SparkSession

from spark_quick_start.orchestration.transformers.state import PipelineState

if TYPE_CHECKING:
    from spark_quick_start.adapters.platform_adapter import PlatformAdapter
    from spark_quick_start.logger import OrchestratorLogger
    from spark_quick_start.orchestration.models import (
        GlobalContext,
        LoggingContext,
        RuntimeContext,
        SCDContext,
        StagingContext,
    )


@dataclass(frozen=True)
class LoadContext:
    """Read-only config envelope shared across all pipeline transformers.

    frozen=True prevents reassignment of LoadContext fields themselves.
    The nested context objects are mutable; transformers must not modify them.
    """
    global_ctx: "GlobalContext"
    staging_ctx: "StagingContext"
    scd_ctx: "SCDContext"
    runtime_ctx: "RuntimeContext"
    logging_ctx: "LoggingContext"


class _TransformerBase(ABC):
    """Shared service attributes, name resolution, and lifecycle hooks.

    Provides ``before_run(ctx)`` and ``after_run(ctx)`` with default logging.
    Subclasses may override them — call ``super()`` to preserve base logging.

    Subclasses receive spark, adapter, and logger via class attributes,
    which are set by the pipeline runner before any method is called.
    """

    _spark: SparkSession | None = None
    _adapter: "PlatformAdapter | None" = None
    _logger: "OrchestratorLogger | None" = None
    _run_start: float = 0.0

    @property
    def _name(self) -> str:
        return type(self).__name__

    def before_run(self, ctx: LoadContext) -> None:
        """Record start time and log. Override and call super() to extend."""
        self._run_start = time.monotonic()
        if self._logger:
            self._logger.info("transformer", tags={"event": "start", "transformer": self._name})

    def after_run(self, ctx: LoadContext) -> None:
        """Log completion with duration_ms. Override and call super() to extend."""
        duration_ms = round((time.monotonic() - self._run_start) * 1000)
        if self._logger:
            self._logger.info(
                "transformer",
                tags={"event": "end", "transformer": self._name},
                metrics=[{"metricName": "duration_ms", "metricValue": duration_ms}],
            )


class SourceTransformer(_TransformerBase):
    """Produces the initial PipelineState — takes no input state.

    Subclasses implement ``_produce(ctx)``. The public ``produce(ctx)``
    is a template that calls:

        before_run(ctx) → _produce(ctx) → validate → after_run(ctx)

    Override ``before_run`` / ``after_run`` and call ``super()`` to extend
    without losing base logging.

    Required columns (always):
    - ``ctx.scd_ctx.business_key_column``
    - ``ctx.scd_ctx.deleted_flag_column``

    Required when ``ctx.scd_ctx.source_system_from_source is True``:
    - ``ctx.scd_ctx.source_system_column``
    """

    @abstractmethod
    def _produce(self, ctx: LoadContext) -> PipelineState:
        """Subclass implementation — produce the initial PipelineState."""

    def produce(self, ctx: LoadContext) -> PipelineState:
        """Template: before_run → _produce → validate → after_run.

        Raises:
            ValueError: If required SCD columns are missing from ``state.df``.
        """
        self.before_run(ctx)
        state = self._produce(ctx)
        self._validate_source_columns(state, ctx)
        self.after_run(ctx)
        return state

    def _validate_source_columns(self, state: PipelineState, ctx: LoadContext) -> None:
        """Raise ValueError if required SCD columns are absent from state.df."""
        columns = set(state.df.columns)
        required = {
            ctx.scd_ctx.business_key_column,
            ctx.scd_ctx.deleted_flag_column,
        }
        if ctx.scd_ctx.source_system_from_source:
            required.add(ctx.scd_ctx.source_system_column)

        missing = required - columns
        if missing:
            raise ValueError(
                f"{type(self).__name__}.produce() output is missing required SCD columns: "
                f"{sorted(missing)}. DataFrame columns: {sorted(columns)}"
            )


class ProcessTransformer(_TransformerBase):
    """Transforms a PipelineState — receives state + ctx, returns state.

    Subclasses implement ``_run(state, ctx)`` for main logic, and may override
    ``before_run`` / ``after_run`` for lifecycle hooks.

    Execution order: before_run → _run → after_run.

    When overriding hooks, call ``super().before_run(ctx)`` /
    ``super().after_run(ctx)`` to preserve base-class logging.
    """

    @abstractmethod
    def _run(self, state: PipelineState, ctx: LoadContext) -> PipelineState:
        """Main transform logic. Raise to halt the pipeline."""

    def before_run(self, state: PipelineState, ctx: LoadContext) -> None:  # type: ignore[override]
        """Log transformer start. Override and call super() to extend."""
        super().before_run(ctx)

    def after_run(self, state: PipelineState, ctx: LoadContext) -> None:  # type: ignore[override]
        """Log transformer completion. Override and call super() to extend."""
        super().after_run(ctx)

    def __call__(self, state: PipelineState, ctx: LoadContext) -> PipelineState:
        """Template: before_run → _run → after_run. Passes through if state.halted."""
        if state.halted:
            return state
        self.before_run(state, ctx)
        result = self._run(state, ctx)
        self.after_run(result, ctx)
        return result
