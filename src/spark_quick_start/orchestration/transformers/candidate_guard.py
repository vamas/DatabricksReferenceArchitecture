"""candidate_guard.py — CandidateGuardTransformer.

Validates that the candidates DataFrame produced by ChangeDetectorTransformer
contains at most one row per business key (+ source system). Raises ValueError
with a sample of the duplicate keys if the invariant is violated.

Place this transformer between ChangeDetectorTransformer and the merger:

    .add(ChangeDetectorTransformer())
    .add(CandidateGuardTransformer())
    .add(NativeSCDMergeTransformer())
"""
from __future__ import annotations

from typing import TYPE_CHECKING

from pyspark.sql import functions as F

from spark_quick_start.orchestration.transformers.base import LoadContext, ProcessTransformer
from spark_quick_start.orchestration.transformers.state import PipelineState

if TYPE_CHECKING:
    pass


class CandidateGuardTransformer(ProcessTransformer):
    """Assert that candidates contain at most one row per (business_key, source_system).

    ChangeDetectorTransformer guarantees this on incremental loads. On Full loads
    the key-absence delete path and the hash-change path are theoretically independent,
    so a single key could appear as both 'changed' and 'deleted'. This transformer
    catches that before the merger sees ambiguous candidates.

    Raises:
        ValueError: when any (business_key, source_system) combination has more
            than one candidate row. The error message includes a sample of the
            offending keys and their change types.

    Args:
        sample_n: Number of duplicate key examples to include in the error message.
    """

    def __init__(self, *, sample_n: int = 5) -> None:
        self._sample_n = sample_n

    def _run(self, state: PipelineState, ctx: LoadContext) -> PipelineState:
        from spark_quick_start.logger import OrchestratorLogger
        logger = self._logger or OrchestratorLogger()

        s = ctx.scd_ctx
        bk = s.business_key_column
        ss = s.source_system_column
        change_type_col = "_change_type"

        candidates = state.df
        serverless = ctx.runtime_ctx.serverless
        dup_keys = (
            candidates
            .groupBy(bk, ss)
            .agg(
                F.count("*").alias("_dup_count"),
                F.collect_list(change_type_col).alias("_change_types"),
            )
            .filter(F.col("_dup_count") > 1)
        )

        if not serverless:
            dup_keys = dup_keys.cache()

        dup_count = dup_keys.count()
        if dup_count == 0:
            if not serverless:
                dup_keys.unpersist()
            candidate_count = candidates.count()
            logger.info(
                f"CandidateGuardTransformer: {candidate_count} candidates, "
                "all business keys unique."
            )
            if candidate_count == 0:
                return state.with_halted("no candidates — source matches target, nothing to merge")
            return state

        samples = dup_keys.limit(self._sample_n).collect()
        if not serverless:
            dup_keys.unpersist()
        lines = [
            f"CandidateGuardTransformer: {dup_count} business key(s) have more than "
            f"one candidate row. Each key must produce exactly one candidate "
            f"(new | changed | deleted) before merging.",
            f"Key columns: [{bk!r}, {ss!r}]",
        ] + [
            f"  {r[bk]!r} / {r[ss]!r} → {r['_change_types']} ({r['_dup_count']} rows)"
            for r in samples
        ]
        raise ValueError("\n".join(lines))
