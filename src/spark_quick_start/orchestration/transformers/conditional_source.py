"""conditional_source.py — ConditionalSourceTransformer.

Selects between two SourceTransformers at runtime based on a predicate,
allowing the pipeline source to vary without pre-parsing the context JSON.
"""
from __future__ import annotations

from typing import Any, Callable, Optional, Union

from spark_quick_start.orchestration.transformers.base import LoadContext, SourceTransformer
from spark_quick_start.orchestration.transformers.state import PipelineState

Predicate = Union[bool, Callable[[LoadContext], bool]]


class ConditionalSourceTransformer(SourceTransformer):
    """Select between two SourceTransformers based on a predicate.

    When the predicate evaluates to True, ``source_if_true`` is used.
    When False, ``source_if_false`` is used.  Both branches receive the
    same spark / adapter / logger injection as a normal SourceTransformer.

    Args:
        predicate: A plain ``bool`` or ``Callable[[LoadContext], bool]``.
        source_if_true: SourceTransformer to run when predicate is True.
        source_if_false: SourceTransformer to run when predicate is False.
        label: Optional name for log messages.

    Example::

        .set_source(
            lambda ctx: bool(ctx.staging_ctx.stages),
            StagingTransformer(),
            DQFTransformer(),
        )
    """

    _ctx_manager: "Any" = None

    def __init__(
        self,
        predicate: Predicate,
        source_if_true: SourceTransformer,
        source_if_false: SourceTransformer,
        label: Optional[str] = None,
    ) -> None:
        if isinstance(predicate, bool):
            self._predicate: Callable[[LoadContext], bool] = lambda _: predicate
        elif callable(predicate):
            self._predicate = predicate
        else:
            raise TypeError(
                f"ConditionalSourceTransformer: predicate must be bool or "
                f"Callable[[LoadContext], bool], got {type(predicate).__name__}"
            )
        self._source_if_true = source_if_true
        self._source_if_false = source_if_false
        self._label = label

    @property
    def _name(self) -> str:
        return self._label or (
            f"{type(self._source_if_true).__name__}|{type(self._source_if_false).__name__}"
        )

    def _produce(self, ctx: LoadContext) -> PipelineState:
        try:
            should_use_true = self._predicate(ctx)
        except Exception as exc:
            raise RuntimeError(
                f"ConditionalSourceTransformer: predicate raised while selecting "
                f"source for {self._name}: {exc}"
            ) from exc

        source = self._source_if_true if should_use_true else self._source_if_false
        source._spark = self._spark
        source._adapter = self._adapter
        source._logger = self._logger
        if hasattr(source, "_ctx_manager"):
            source._ctx_manager = getattr(self, "_ctx_manager", None)

        if self._logger:
            self._logger.info(f"[{self._name}] selected {type(source).__name__}")
        return source._produce(ctx)
