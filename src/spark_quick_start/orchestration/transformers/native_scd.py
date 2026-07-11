"""
native_scd.py — NativeSCDMergeTransformer and NativeSCDAppendTransformer.

Consume the candidates DataFrame produced by ChangeDetectorTransformer, stamp
SCD2 audit fields (scdEffectiveFrom, scdEffectiveTo, scdCurrentFlag, scdCorrelationId),
build SCD2 close-out rows, and delegate to existing execute_scd_merge /
execute_scd_append helpers from load_pipeline.py.

"""
from __future__ import annotations

import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING

from pyspark.sql import functions as F

from spark_quick_start.orchestration.transformers._pipeline import (
    capture_merge_statistics,
    execute_scd_append,
    execute_scd_merge,
    get_high_watermark,
    load_target_dataframe,
)
from spark_quick_start.orchestration.models import SCDContext
from spark_quick_start.orchestration.transformers._constants import Constants
from spark_quick_start.orchestration.transformers.base import LoadContext, ProcessTransformer
from spark_quick_start.orchestration.transformers.protocols import HWMProvider
from spark_quick_start.orchestration.transformers.state import PipelineState

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

_CHANGE_TYPE = "_change_type"
_PREV_VERSION = "_prev_scdVersion"  # internal routing only — dropped by _drop_internal() before any Silver write
_INTERNAL_COLS = frozenset({_CHANGE_TYPE, _PREV_VERSION})


def _stamp_audit(df: "DataFrame", s: "SCDContext", scd_effective_from: "datetime", correlation_id: str) -> "DataFrame":
    """Stamp scdEffectiveFrom, scdEffectiveTo (MAX), scdCurrentFlag, scdCorrelationId.

    scd_effective_from must be a timezone-aware datetime — F.lit() serializes it as UTC,
    avoiding session-timezone drift on non-UTC Spark clusters.
    """
    return (
        df
        .withColumn(s.effective_from_column, F.lit(scd_effective_from).cast("timestamp"))
        .withColumn(s.effective_to_column, F.to_timestamp(F.lit(Constants.DEFAULT_MAX_TIMESTAMP)))
        .withColumn(s.current_flag_column, F.lit(s.current_flag_value))
        .withColumn(s.correlation_id_column, F.lit(correlation_id))
    )


def _drop_internal(df: "DataFrame") -> "DataFrame":
    """Drop pipeline-internal columns before registering as a staging view."""
    return df.drop(*[c for c in _INTERNAL_COLS if c in df.columns])


class NativeSCDMergeTransformer(ProcessTransformer, HWMProvider):
    """Stamp SCD2 audit fields, build close-out rows, and execute Delta MERGE.

    Reads candidates from state.df (produced by ChangeDetectorTransformer). Stamps
    scdEffectiveFrom, scdEffectiveTo, scdCurrentFlag, scdCorrelationId. For SCD2,
    builds close-out rows by joining changed candidates against state.frames["target"]
    on (business_key, _prev_scdVersion, source_system). Delegates to execute_scd_merge.

    Implements HWMProvider — LoadOrchestrator reads hwm_before/after/column after the
    pipeline completes. A DQF transformer registered earlier in the pipeline takes
    precedence because LoadOrchestrator picks the first HWMProvider with a non-None
    hwm_after.

    After __call__: .inserted, .updated, .hwm_before, .hwm_after, .hwm_column are set.

    Requires self._spark to be set (injected by the pipeline runner).
    """

    def __init__(self) -> None:
        self.inserted: int = 0
        self.updated: int = 0
        self.hwm_before: str | None = None
        self.hwm_after: str | None = None
        self.hwm_column: str | None = None

    def _run(self, state: PipelineState, ctx: LoadContext) -> PipelineState:
        from spark_quick_start.logger import OrchestratorLogger
        logger = self._logger or OrchestratorLogger()

        s = ctx.scd_ctx
        bk = s.business_key_column
        ss = s.source_system_column
        target_path = ctx.global_ctx.target_table_path
        correlation_id = ctx.runtime_ctx.correlation_id or ""

        # Bind timestamps as Python UTC datetimes — F.lit() serializes UTC offset, keeping
        # effective_from and effective_to consistent regardless of Spark session timezone.
        scd_effective_from = datetime.now(timezone.utc)
        scd_effective_to_closeout = scd_effective_from - timedelta(microseconds=1)

        candidates = state.df

        # Resolve target frame once — used by both SCD2 close-out blocks below
        tgt = state.frames.get("target")

        # Build renamed target once to avoid duplicate rename loops in Groups B and C
        tgt_r: "DataFrame | None" = None
        if tgt is not None:
            tgt_r = tgt
            for col_name in tgt.columns:
                tgt_r = tgt_r.withColumnRenamed(col_name, f"_tgt_{col_name}")

        # ── Group A: new + changed with audit fields ──────────────────────────
        group_a = _stamp_audit(
            candidates.filter(F.col(_CHANGE_TYPE).isin("new", "changed")),
            s, scd_effective_from, correlation_id,
        )

        merged = group_a

        # ── Group B: SCD2 close-out rows for changed + deleted keys ──────────────
        # Both "changed" and "deleted" candidates require closing out the current
        # target row (scdCurrentFlag='N', scdEffectiveTo=now-1μs) regardless of
        # load type — the old version must no longer be current before the new one
        # is inserted.
        if s.scd_type == "scd2":
            needs_closeout = candidates.filter(F.col(_CHANGE_TYPE).isin("changed", "deleted"))
            if tgt_r is not None and not needs_closeout.isEmpty():
                closeout_keys = needs_closeout.select(
                    F.col(bk).alias("_key_bk"),
                    F.col(ss).alias("_key_ss"),
                    F.col(_PREV_VERSION).alias("_key_ver"),
                )
                close_outs = (
                    closeout_keys.join(
                        tgt_r,
                        (F.col("_key_bk") == F.col(f"_tgt_{bk}")) &
                        (F.col("_key_ss") == F.col(f"_tgt_{ss}")) &
                        (F.col("_key_ver") == F.col(f"_tgt_{s.version_column}")),
                        "inner",
                    )
                    .select([F.col(f"_tgt_{c}").alias(c) for c in tgt.columns])
                    .withColumn(s.current_flag_column, F.lit("N"))
                    .withColumn(
                        s.effective_to_column,
                        F.lit(scd_effective_to_closeout).cast("timestamp"),
                    )
                )
                merged = merged.unionByName(close_outs, allowMissingColumns=True)

        # ── Group D: new soft-delete version rows (deleted → insert new version) ──
        # Each deleted entity needs a new version row (version = prev + 1, deleted_flag = Y)
        # in addition to the close-out from Group C.  The scdHash from ChangeDetectorTransformer
        # is already correct for both source-deleted and full-load-deleted candidates.
        if s.scd_type == "scd2":
            deleted_candidates = candidates.filter(F.col(_CHANGE_TYPE) == "deleted")
            if not deleted_candidates.isEmpty():
                new_deleted = deleted_candidates.withColumn(
                    s.version_column, F.col(_PREV_VERSION) + 1
                )
                group_d = _stamp_audit(new_deleted, s, scd_effective_from, correlation_id)
                merged = merged.unionByName(group_d, allowMissingColumns=True)

        # ── Register staging view and execute MERGE ───────────────────────────
        final = _drop_internal(merged)
        view_name = f"_fqs_native_merge_{uuid.uuid4().hex}"
        final.createOrReplaceTempView(view_name)

        if self._adapter.delta_table_exists(self._spark, target_path):
            try:
                self.hwm_before = get_high_watermark(self._spark, target_path, self._adapter)
            except Exception:
                pass

        pre_version = execute_scd_merge(self._spark, s, target_path, view_name, self._adapter, logger)
        self.inserted, self.updated, _ = capture_merge_statistics(
            self._spark, target_path, pre_version, self._adapter, logger
        )
        try:
            self.hwm_after = get_high_watermark(self._spark, target_path, self._adapter)
        except Exception:
            pass
        self.hwm_column = s.effective_from_column

        return state

    def after_run(self, state: PipelineState, ctx: LoadContext) -> None:
        duration_ms = round((time.monotonic() - self._run_start) * 1000)
        if self._logger:
            self._logger.info(
                "transformer",
                tags={"event": "end", "transformer": self._name},
                metrics=[
                    {"metricName": "duration_ms", "metricValue": duration_ms},
                    {"metricName": "inserted", "metricValue": self.inserted},
                    {"metricName": "updated", "metricValue": self.updated},
                ],
            )


class NativeSCDAppendTransformer(ProcessTransformer, HWMProvider):
    """Stamp audit fields on new/changed rows, filter out deleted, execute append merge.

    Deleted rows are excluded — the _change_type routing column from ChangeDetectorTransformer
    makes this safe without requiring close-out row assembly.

    Implements HWMProvider — see NativeSCDMergeTransformer for priority rules.

    After __call__: .inserted, .hwm_before, .hwm_after, .hwm_column are set.

    Requires self._spark to be set (injected by the pipeline runner).
    """

    def __init__(self) -> None:
        self.inserted: int = 0
        self.hwm_before: str | None = None
        self.hwm_after: str | None = None
        self.hwm_column: str | None = None

    def _run(self, state: PipelineState, ctx: LoadContext) -> PipelineState:
        from spark_quick_start.logger import OrchestratorLogger
        logger = self._logger or OrchestratorLogger()

        s = ctx.scd_ctx
        target_path = ctx.global_ctx.target_table_path
        correlation_id = ctx.runtime_ctx.correlation_id or ""
        scd_effective_from = datetime.now(timezone.utc)

        insert_rows = _stamp_audit(
            state.df.filter(F.col(_CHANGE_TYPE).isin("new", "changed")),
            s, scd_effective_from, correlation_id,
        )
        final = _drop_internal(insert_rows)
        view_name = f"_fqs_native_append_{uuid.uuid4().hex}"
        final.createOrReplaceTempView(view_name)

        if self._adapter.delta_table_exists(self._spark, target_path):
            try:
                self.hwm_before = get_high_watermark(self._spark, target_path, self._adapter)
            except Exception:
                pass

        pre_version = execute_scd_append(self._spark, s, target_path, view_name, self._adapter, logger)
        self.inserted, _, _ = capture_merge_statistics(
            self._spark, target_path, pre_version, self._adapter, logger
        )
        try:
            self.hwm_after = get_high_watermark(self._spark, target_path, self._adapter)
        except Exception:
            pass
        self.hwm_column = s.effective_from_column

        return state

    def after_run(self, state: PipelineState, ctx: LoadContext) -> None:
        duration_ms = round((time.monotonic() - self._run_start) * 1000)
        if self._logger:
            self._logger.info(
                "transformer",
                tags={"event": "end", "transformer": self._name},
                metrics=[
                    {"metricName": "duration_ms", "metricValue": duration_ms},
                    {"metricName": "inserted", "metricValue": self.inserted},
                ],
            )
