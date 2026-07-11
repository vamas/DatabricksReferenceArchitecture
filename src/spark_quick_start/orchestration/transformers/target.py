"""
target.py — TargetTableTransformer.

Loads the current Silver/target DataFrame and stashes it in
PipelineState.frames["target"] for use by DetectChangesTransformer.
"""
from __future__ import annotations

from spark_quick_start.orchestration.transformers._pipeline import load_target_dataframe
from spark_quick_start.orchestration.transformers.base import LoadContext, ProcessTransformer
from spark_quick_start.orchestration.transformers.state import PipelineState


class TargetTableTransformer(ProcessTransformer):
    """Load the target (Silver) table and stash it as frames["target"].

    The primary DataFrame (staged data) passes through unchanged.
    DetectChangesTransformer reads frames["target"] in the next step.

    Example usage::

        transformer = TargetTableTransformer()
        transformer._spark = spark
        state = transformer(state, ctx)
        # state.frames["target"] is now the Silver Delta table DataFrame
        # state.df is unchanged (still the staged DataFrame)
    """

    def _run(self, state: PipelineState, ctx: LoadContext) -> PipelineState:
        """Load the target table and return updated state with frames["target"] set.

        Args:
            state: Current pipeline state carrying the staged DataFrame as ``state.df``.
            ctx: Load context supplying ``scd_ctx`` and ``global_ctx.target_table_path``.

        Returns:
            A new :class:`PipelineState` with ``frames["target"]`` set to the Silver
            DataFrame and ``df`` left unchanged.
        """
        from spark_quick_start.logger import OrchestratorLogger

        logger = self._logger or OrchestratorLogger()
        _, target_df = load_target_dataframe(
            self._spark, ctx.scd_ctx,
            ctx.global_ctx.target_table_path, self._adapter, logger,
        )
        # target_df is None on first load (table not yet created).
        # DetectChangesTransformer passes it to prepare_merge_candidates which
        # accepts Optional[DataFrame] and treats None as an empty target.
        return state.with_frame("target", target_df)
