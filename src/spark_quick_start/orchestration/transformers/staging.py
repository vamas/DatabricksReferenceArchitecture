"""
staging.py — StagingTransformer.

Wraps the staging notebook execution branch previously in
LoadOrchestrator._execute_data_acquisition() (Branch A).

StagingTransformer requires a LoadContextManager instance (it calls
ctx_manager.build_staging_phase_context(idx, nb_name)). The pipeline
runner wires _ctx_manager at .run() time alongside _spark/_adapter.

Structural exception: this transformer intentionally imports
notebook_executor.NotebookExecutor and staging_pipeline.execute_staging_phases
from the wider orchestration layer. These are orchestration wiring, not data
pipeline logic. StagingTransformer bridges the transformer pipeline and the
notebook execution layer. If full isolation is ever needed, inject executor
and staging_phases_fn as callables at __init__ time instead.
"""
from __future__ import annotations

from typing import TYPE_CHECKING

from spark_quick_start.orchestration.transformers._pipeline import (
    load_staged_dataframe,
    validate_and_merge_staging_tables,
)
from spark_quick_start.orchestration.notebook_executor import NotebookExecutor
from spark_quick_start.orchestration.staging_pipeline import execute_staging_phases
from spark_quick_start.orchestration.transformers.base import LoadContext, SourceTransformer
from spark_quick_start.orchestration.transformers.state import PipelineState

if TYPE_CHECKING:
    from spark_quick_start.orchestration.context_manager import LoadContextManager


class StagingTransformer(SourceTransformer):
    """Execute staging notebooks and return the merged staged DataFrame.

    Supports sequential, parallel, and batched-parallel execution modes
    as configured in the LoadContextManager's runtime_ctx.

    Requires _ctx_manager to be wired by the pipeline runner before produce()
    is called. _ctx_manager provides build_staging_phase_context() used by
    execute_staging_phases.
    """

    _ctx_manager: "LoadContextManager | None" = None

    def _produce(self, ctx: LoadContext) -> PipelineState:
        from spark_quick_start.logger import OrchestratorLogger

        logger = self._logger or OrchestratorLogger()
        executor = NotebookExecutor(self._adapter, logger)

        table_paths = execute_staging_phases(self._ctx_manager, executor, logger)

        if self._ctx_manager.global_ctx.staging_table_schema:
            validate_and_merge_staging_tables(
                self._spark,
                table_paths,
                self._ctx_manager.global_ctx.staging_table_schema,
                self._ctx_manager.global_ctx.staging_table_path,
                self._adapter,
                logger,
            )
        else:
            logger.info("No schema validation configured — skipping merge step")

        df = load_staged_dataframe(
            self._spark, self._ctx_manager.global_ctx.staging_table_path, self._adapter, logger
        )
        return PipelineState(df=df)
