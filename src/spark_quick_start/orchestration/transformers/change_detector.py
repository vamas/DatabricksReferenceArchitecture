"""
change_detector.py — ChangeDetectorTransformer.

Pure-PySpark SCD change detection.

Output contract per row (unchanged rows dropped):
  - all source business columns
  - {hash_column}     (long)   — xxhash64 over non-excluded business columns;
                                 order and null strategy depend on transformer variant:
                                 ChangeDetectorTransformer uses alphabetical sort with
                                 NULL sentinels; GracefulChangeDetectorTransformer uses
                                 staging_table_schema declaration order and drops
                                 trailing NULLs.
  - {version_column}  (long)   — 1 for new; tgt+1 for SCD2 changed; 1 for SCD1 changed; tgt for deleted
  - _prev_scdVersion (long) — NULL for new; tgt.version for changed/deleted
  - {row_key_column}  (string) — business_key cast to string (raw, default) or sha2(business_key, 256)
                       when SCDContext.scd_row_hashing=True; name set by SCDContext.row_key_column
  - {deleted_flag_column} (string) — "Y"/"N"
  - {source_system_column} (string) — from global_ctx or source column
  - _change_type (string) — "new" | "changed" | "deleted"

Column names are configured via ColumnNamingPolicy passed to SCDContext.

If SCDContext.source_deleted_flag_column is configured:
  - The control column is excluded from hash computation.
  - On first load: rows where the flag equals deleted_flag_value are dropped
    (no target row exists to close out).
  - On incremental/full load: rows where the flag equals deleted_flag_value
    AND a matching target row exists are emitted as _change_type="deleted".
    Rows with the flag set but no matching target are silently skipped.
  - The control column is NOT present in the output schema.

Audit fields (effective_from, effective_to, current_flag, correlation_id)
are NOT stamped here — those are the responsibility of each merger.
"""
from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING

from pyspark.sql import functions as F

from spark_quick_start.orchestration.transformers._constants import Constants
from spark_quick_start.orchestration.transformers.base import LoadContext, ProcessTransformer
from spark_quick_start.orchestration.transformers.state import PipelineState
from spark_quick_start.orchestration.transformers._validation import assert_no_dups

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame

_CHANGE_TYPE = "_change_type"
_PREV_VERSION = "_prev_scdVersion"  # internal routing only — never written to Silver; consumed by NativeSCDMergeTransformer to locate the close-out target row


def _graceful_hash_expr(
    schema_cols: list[str],
    null_token: str,
    separator: str,
) -> "Column":
    """Return a static when()-chain Column for trailing-null-trimmed hash.

    Scans schema_cols right-to-left. The first (rightmost) non-null column
    defines the slice boundary; columns up to that index are concatenated with
    interior NULLs replaced by null_token. Trailing NULLs are omitted entirely.

    Hash of all-null row: xxhash64('') — stable, no sentinel ambiguity.
    """
    if not schema_cols:
        raise ValueError("_graceful_hash_expr requires at least one column in schema_cols")
    coalesced = [F.coalesce(F.col(c).cast("string"), F.lit(null_token)) for c in schema_cols]
    # Fallback when every column is null
    expr: "Column" = F.xxhash64(F.lit(""))
    # Build conditions from right-to-left.
    # Branch i fires when schema_cols[i] is non-null AND all cols after i are null
    # (i.e., i is the index of the rightmost non-null column).
    # We accumulate by wrapping: innermost = rightmost column branch.
    for i in range(len(schema_cols) - 1, -1, -1):
        all_after_null = [F.col(schema_cols[j]).isNull() for j in range(i + 1, len(schema_cols))]
        condition = F.col(schema_cols[i]).isNotNull()
        for c in all_after_null:
            condition = condition & c
        expr = F.when(
            condition,
            F.xxhash64(F.concat_ws(separator, *coalesced[: i + 1])),
        ).otherwise(expr)
    return expr


class ChangeDetectorTransformer(ProcessTransformer):
    """Detect SCD changes and return a minimal candidates DataFrame using pure PySpark.

    Reads state.df (staged source) and state.frames["target"] (Silver current-flag
    rows stashed by TargetTableTransformer). Classifies each row as new, changed, or
    deleted. Unchanged rows are dropped. Computes scdHash, scdVersion, _prev_scdVersion,
    scdRowKey. Does NOT stamp audit fields — those belong to each merger implementation.

    Args:
        exclude_from_hash: Additional columns to exclude from hash computation beyond
            the default set (business key, source system, correlation ID, deleted flag,
            scdRowKey, scdHash, scdVersion).
        target_frame_key: Key under which TargetTableTransformer stashed the Silver df.
        hash_null_token: Sentinel substituted for SQL NULL before hashing.
        hash_separator: Separator for concat_ws in the hash expression.
    """

    def __init__(
        self,
        *,
        exclude_from_hash: Sequence[str] | None = None,
        target_frame_key: str = "target",
        hash_null_token: str = "<NULL>",
        hash_separator: str = "~",
        debug_hash_string_column: str | None = None,
    ) -> None:
        self._exclude_from_hash = list(exclude_from_hash or [])
        self._target_frame_key = target_frame_key
        self._hash_null_token = hash_null_token
        self._hash_separator = hash_separator
        self._debug_hash_string_column = debug_hash_string_column

    def _ordered_hash_cols(
        self,
        src_columns: list[str],
        excluded: set[str],
        ctx: "LoadContext",
    ) -> list[str]:
        """Return columns to hash in the order used by this strategy (alphabetical)."""
        return sorted(c for c in src_columns if c not in excluded)

    def _hash_string_expr(self, hash_cols: list[str]) -> "Column":
        """Return the concatenated string Column that is fed into the hash function.

        Used for the optional ``debug_hash_string_column`` so the pre-hash value
        is visible in the output DataFrame for troubleshooting.
        """
        return F.concat_ws(
            self._hash_separator,
            *[F.coalesce(F.col(c).cast("string"), F.lit(self._hash_null_token))
              for c in hash_cols],
        )

    def _hash_column_expr(self, hash_cols: list[str]) -> "Column":
        """Return a Column expression for scdHash given the ordered column list."""
        return F.xxhash64(self._hash_string_expr(hash_cols))

    def _run(self, state: PipelineState, ctx: LoadContext) -> PipelineState:
        from spark_quick_start.logger import OrchestratorLogger
        logger = self._logger or OrchestratorLogger()

        s = ctx.scd_ctx
        bk = s.business_key_column
        ss = s.source_system_column

        # Guard: reject inbound SCD metadata
        scd_meta = {s.version_column, s.hash_column}
        collisions = scd_meta & set(state.df.columns)
        if collisions:
            raise ValueError(
                f"{type(self).__name__}: staged DataFrame already contains SCD metadata "
                f"columns {sorted(collisions)}. Remove them upstream."
            )
        if s.scd_type not in ("scd1", "scd2"):
            raise ValueError(
                f"{type(self).__name__}: unsupported scd_type '{s.scd_type}'. "
                f"Expected 'scd1' or 'scd2'."
            )

        # Guard: required source columns must be present before any Spark ops
        _missing = [
            col for col in [bk, s.source_deleted_flag_column]
            if col is not None and col not in state.df.columns
        ]
        if _missing:
            raise ValueError(
                f"{type(self).__name__}: required source column(s) missing from staged "
                f"DataFrame: {_missing}. Available: {list(state.df.columns)}"
            )

        # Source preparation
        src = state.df
        if not s.source_system_from_source:
            src = src.withColumn(ss, F.lit(ctx.global_ctx.source_system))

        # scdRowKey — raw BK by default; SHA-256 when scd_row_hashing=True
        row_key_expr = (
            F.sha2(F.col(bk).cast("string"), 256)
            if s.scd_row_hashing
            else F.col(bk).cast("string")
        )
        src = src.withColumn(s.row_key_column, row_key_expr)

        # scdHash — over sorted non-excluded columns
        excluded = (
            {bk, ss, s.correlation_id_column, s.deleted_flag_column, s.row_key_column}
            | scd_meta
            | set(self._exclude_from_hash)
            | set(s.exclude_from_hash)
        )
        if s.source_deleted_flag_column:
            excluded = excluded | {s.source_deleted_flag_column}
        hash_cols = self._ordered_hash_cols(list(src.columns), excluded, ctx)
        if self._debug_hash_string_column:
            src = src.withColumn(self._debug_hash_string_column, self._hash_string_expr(hash_cols))
        src = src.withColumn(s.hash_column, self._hash_column_expr(hash_cols))

        # Join and classify
        tgt = state.frames.get(self._target_frame_key)
        first_load = tgt is None or tgt.isEmpty()

        if first_load:
            logger.info("First load — all source rows classified as new")
            src_for_first_load = src
            if s.source_deleted_flag_column:
                src_for_first_load = src.filter(
                    F.col(s.source_deleted_flag_column) != F.lit(s.deleted_flag_value)
                )
            # Exclude source_deleted_flag_column from output (control column, not business column)
            excluded_cols = {s.source_deleted_flag_column} if s.source_deleted_flag_column else set()
            src_col_refs = [F.col(c) for c in src_for_first_load.columns if c not in excluded_cols]
            candidates = (src_for_first_load
                .select(
                    *src_col_refs,
                    F.lit("new").alias(_CHANGE_TYPE),
                    F.lit(1).cast("long").alias(s.version_column),
                    F.lit(None).cast("long").alias(_PREV_VERSION),
                    F.lit(Constants.FLAG_NOT_DELETED).alias(s.deleted_flag_column),
                )
            )
        else:
            # Prefix tgt columns to avoid join ambiguity
            tgt_r = tgt
            for col_name in tgt.columns:
                tgt_r = tgt_r.withColumnRenamed(col_name, f"_tgt_{col_name}")

            join_cond = (
                (src[bk] == tgt_r[f"_tgt_{bk}"]) &
                (src[ss] == tgt_r[f"_tgt_{ss}"])
            )
            joined = src.join(tgt_r, join_cond, "left")

            is_source_deleted = (
                F.col(s.source_deleted_flag_column) == F.lit(s.deleted_flag_value)
                if s.source_deleted_flag_column
                else F.lit(False)
            )
            is_new = F.col(f"_tgt_{bk}").isNull() & ~is_source_deleted
            is_changed = (~F.col(f"_tgt_{bk}").isNull()) & ~is_source_deleted & (
                (F.col(s.hash_column) != F.col(f"_tgt_{s.hash_column}"))
                | (F.col(f"_tgt_{s.deleted_flag_column}") == F.lit(Constants.FLAG_DELETED))
            )

            if s.scd_type == "scd2":
                new_version = (
                    F.when(is_new, F.lit(1).cast("long"))
                    .when(is_changed, (F.col(f"_tgt_{s.version_column}") + 1).cast("long"))
                )
            else:  # scd1
                new_version = F.when(is_new | is_changed, F.lit(1).cast("long"))

            prev_version = (
                F.when(is_new, F.lit(None).cast("long"))
                .otherwise(F.col(f"_tgt_{s.version_column}").cast("long"))
            )

            change_type = (
                F.when(is_new, F.lit("new"))
                .when(is_changed, F.lit("changed"))
            )

            # Exclude source_deleted_flag_column from output (control column, not business column)
            excluded_cols = {s.source_deleted_flag_column} if s.source_deleted_flag_column else set()
            src_col_refs = [F.col(c) for c in src.columns if c not in excluded_cols]
            active = (joined
                .filter(is_new | is_changed)
                .select(
                    *src_col_refs,
                    new_version.alias(s.version_column),
                    prev_version.alias(_PREV_VERSION),
                    change_type.alias(_CHANGE_TYPE),
                    F.lit(Constants.FLAG_NOT_DELETED).alias(s.deleted_flag_column),
                )
            )

            # Source-deleted: rows where source flag = deleted_flag_value and tgt row exists
            is_deleted_from_src = F.col(f"_tgt_{bk}").isNotNull() & is_source_deleted
            src_deleted = (joined
                .filter(is_deleted_from_src)
                .select(
                    *src_col_refs,
                    F.col(f"_tgt_{s.version_column}").cast("long").alias(s.version_column),
                    F.col(f"_tgt_{s.version_column}").cast("long").alias(_PREV_VERSION),
                    F.lit("deleted").alias(_CHANGE_TYPE),
                    F.lit(Constants.FLAG_DELETED).alias(s.deleted_flag_column),
                )
            )

            if s.load_type == "Full" and src.isEmpty():
                tgt_count = tgt.count()
                raise ValueError(
                    f"{type(self).__name__}: Full load aborted — source DataFrame has 0 rows "
                    f"but target has {tgt_count} rows. Merging would delete all target records. "
                    "Fix staging before re-running."
                )

            if s.load_type == "Full":
                src_keys = src.select(F.col(bk), F.col(ss))
                # Select only columns present in active (minus the synthetic ones) from tgt
                # to prevent audit columns (scdEffectiveFrom, scdEffectiveTo, etc.) leaking in.
                tgt_business_cols = [
                    c for c in active.columns
                    if c not in {_CHANGE_TYPE, _PREV_VERSION}
                    and c in tgt.columns
                ]
                deleted = (tgt
                    .join(src_keys, [bk, ss], "left_anti")
                    .select(*tgt_business_cols)
                    .withColumn(_CHANGE_TYPE, F.lit("deleted"))
                    .withColumn(_PREV_VERSION, F.col(s.version_column).cast("long"))
                    .withColumn(s.deleted_flag_column, F.lit(Constants.FLAG_DELETED))
                )
                candidates = active.unionByName(src_deleted).unionByName(deleted)
            else:
                candidates = active.unionByName(src_deleted)

        assert_no_dups(
            candidates,
            ctx.global_ctx.entity_name,
            key_columns=[bk, s.version_column, ss],
            serverless=ctx.runtime_ctx.serverless,
        )
        return state.with_df(candidates)


class GracefulChangeDetectorTransformer(ChangeDetectorTransformer):
    """Schema-order, trailing-null-trimming variant of ChangeDetectorTransformer.

    Uses the field declaration order from ``staging_table_schema`` (not alphabetical
    sort) and drops trailing NULL columns from the hash so that adding a new nullable
    column to the schema never triggers spurious SCD2 version bumps on rows where
    the new column is NULL.

    Interior NULLs (where a non-null column follows in schema order) are preserved
    using the standard ``hash_null_token`` sentinel — identical to the classic strategy.

    Requires ``ctx.global_ctx.staging_table_schema`` to be set (the same StructType
    JSON dict used by DQFTransformer schema enforcement). All other constructor
    parameters are inherited from ``ChangeDetectorTransformer``.

    Example::

        # Before — alphabetical order, trailing NULLs sentinelled
        ChangeDetectorTransformer()

        # After — schema declaration order, trailing NULLs dropped
        GracefulChangeDetectorTransformer()
    """

    def _ordered_hash_cols(
        self,
        src_columns: list[str],
        excluded: set[str],
        ctx: "LoadContext",
    ) -> list[str]:
        """Return hash columns in staging_table_schema declaration order."""
        schema_json = ctx.global_ctx.staging_table_schema
        if not schema_json:
            raise ValueError(
                f"{type(self).__name__} requires staging_table_schema in global_context. "
                "Set it to a StructType JSON dict, or use ChangeDetectorTransformer "
                "for alphabetical-sort hashing."
            )
        from pyspark.sql.types import StructType as _StructType
        declared = _StructType.fromJson(schema_json).fieldNames()
        src_set = set(src_columns)
        return [c for c in declared if c not in excluded and c in src_set]

    def _hash_string_expr(self, hash_cols: list[str]) -> "Column":
        """Return the trailing-null-trimmed concatenated string (pre-hash) for debugging."""
        if not hash_cols:
            return F.lit("")
        coalesced = [F.coalesce(F.col(c).cast("string"), F.lit(self._hash_null_token)) for c in hash_cols]
        expr: "Column" = F.lit("")
        for i in range(len(hash_cols) - 1, -1, -1):
            all_after_null = [F.col(hash_cols[j]).isNull() for j in range(i + 1, len(hash_cols))]
            condition = F.col(hash_cols[i]).isNotNull()
            for c in all_after_null:
                condition = condition & c
            expr = F.when(condition, F.concat_ws(self._hash_separator, *coalesced[: i + 1])).otherwise(expr)
        return expr

    def _hash_column_expr(self, hash_cols: list[str]) -> "Column":
        """Return the graceful trailing-null-trimmed hash expression."""
        return _graceful_hash_expr(hash_cols, self._hash_null_token, self._hash_separator)
