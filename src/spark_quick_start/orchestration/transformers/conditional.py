"""conditional.py — ConditionalTransformer.

Wraps any ProcessTransformer and skips it when a predicate is False.
Predicate is evaluated once per pipeline run, before the inner transformer.
"""
from __future__ import annotations

from typing import Callable, Optional, Union

from spark_quick_start.orchestration.transformers.base import LoadContext, ProcessTransformer
from spark_quick_start.orchestration.transformers.state import PipelineState

Predicate = Union[bool, Callable[[LoadContext], bool]]


class ConditionalTransformer(ProcessTransformer):
    """Wraps a ProcessTransformer and skips it when a predicate is False.

    When the predicate evaluates to False the input ``state`` is returned
    unchanged (identity passthrough) and a DEBUG log entry is emitted.
    When True the inner transformer is called normally.

    Args:
        predicate: A plain ``bool`` or ``Callable[[LoadContext], bool]``.
            Evaluated once per ``run()`` call after ``LoadContext`` is built.
            A plain ``bool`` is normalised to a constant lambda at construction.
        transformer: The ``ProcessTransformer`` to conditionally apply.
        label: Optional human-readable name for this conditional step.
            Used in log messages and ``__repr__`` instead of the inner
            transformer's class name.

    Raises:
        TypeError: If ``predicate`` is neither ``bool`` nor callable.
        RuntimeError: If ``predicate`` itself raises; wraps the original
            exception and includes the step name for diagnostics.

    Example::

        .add_if(
            lambda ctx: ctx.scd_ctx.load_type == "Incremental",
            MarkRowAsDeletedTransformer(...),
            label="soft-delete on incremental",
        )
    """

    def __init__(
        self,
        predicate: Predicate,
        transformer: ProcessTransformer,
        label: Optional[str] = None,
    ) -> None:
        if isinstance(predicate, bool):
            self._predicate: Callable[[LoadContext], bool] = lambda _: predicate
        elif callable(predicate):
            self._predicate = predicate
        else:
            raise TypeError(
                f"ConditionalTransformer: predicate must be bool or "
                f"Callable[[LoadContext], bool], got {type(predicate).__name__}"
            )
        self._transformer = transformer
        self._label = label

    @property
    def _name(self) -> str:
        return self._label or type(self._transformer).__name__

    def __repr__(self) -> str:
        return f"ConditionalTransformer({self._name})"

    def _run(self, state: PipelineState, ctx: LoadContext) -> PipelineState:
        # Forward injected services to the inner transformer before any branch.
        self._transformer._spark = self._spark
        self._transformer._adapter = self._adapter
        self._transformer._logger = self._logger

        try:
            should_run = self._predicate(ctx)
        except Exception as exc:
            raise RuntimeError(
                f"ConditionalTransformer: predicate raised while evaluating "
                f"whether to run {self._name}: {exc}"
            ) from exc

        if not should_run:
            if self._logger:
                self._logger.log(f"Skipping {self._name}: predicate evaluated to False")
            return state
        return self._transformer(state, ctx)
