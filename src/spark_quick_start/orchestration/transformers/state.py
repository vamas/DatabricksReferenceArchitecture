"""
state.py — PipelineState: the immutable bundle that flows through the pipeline.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


@dataclass
class PipelineState:
    """Carries the primary DataFrame and any named secondary DataFrames.

    Immutable by convention — use with_df / with_frame / with_halted to produce new states.

    Attributes:
        df: The primary DataFrame flowing through the pipeline.
        frames: Named secondary DataFrames (e.g. "target" for the Silver table).
        halted: When True, downstream ProcessTransformers skip execution and pass
            the state through unchanged. Set via with_halted().
        halt_reason: Human-readable explanation of why the pipeline was halted.
    """

    df: "DataFrame"
    frames: dict[str, "DataFrame"] = field(default_factory=dict)
    halted: bool = False
    halt_reason: str = ""

    def with_df(self, df: "DataFrame") -> "PipelineState":
        """Return a new PipelineState with df replaced; frames and halt flag unchanged."""
        return PipelineState(df=df, frames=dict(self.frames), halted=self.halted, halt_reason=self.halt_reason)

    def with_frame(self, name: str, df: "DataFrame") -> "PipelineState":
        """Return a new PipelineState with an additional named frame; primary df unchanged."""
        return PipelineState(df=self.df, frames={**self.frames, name: df}, halted=self.halted, halt_reason=self.halt_reason)

    def with_halted(self, reason: str) -> "PipelineState":
        """Return a new PipelineState with halted=True and the given reason."""
        return PipelineState(df=self.df, frames=dict(self.frames), halted=True, halt_reason=reason)

    def with_updates(
        self,
        df: "DataFrame | None" = None,
        **frames: "DataFrame",
    ) -> "PipelineState":
        """Return a new PipelineState with df and/or named frames replaced in one step.

        Args:
            df: Replacement primary DataFrame. When ``None``, the current ``df`` is kept.
            **frames: Named secondary DataFrames to add or overwrite. Existing frames
                not mentioned here are preserved unchanged.

        Example::

            # Replace df and stash a side-car in one call
            return state.with_updates(df=candidates_df, candidates=candidates_df)

            # Add a frame without touching df
            return state.with_updates(target=target_df)
        """
        return PipelineState(
            df=df if df is not None else self.df,
            frames={**self.frames, **frames},
            halted=self.halted,
            halt_reason=self.halt_reason,
        )
