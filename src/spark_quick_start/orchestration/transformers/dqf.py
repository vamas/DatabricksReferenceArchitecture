"""
dqf.py — DQFTransformer.

Wraps the DQF-only pipeline branch previously in
LoadOrchestrator._execute_data_acquisition() (Branch B).
"""
from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Any

from pyspark.sql.types import StructType

from spark_quick_start.orchestration.transformers._constants import Constants
from spark_quick_start.orchestration.transformers.base import LoadContext, SourceTransformer
from spark_quick_start.orchestration.transformers.protocols import HWMProvider
from spark_quick_start.orchestration.transformers.state import PipelineState
from spark_quick_start.orchestration.transformers._validation import compare_schemas_primitive_ignore_order

try:
    from spark_quick_start.fabric_dqf import build_dataframe, convert_legacy_spec  # type: ignore
except ImportError:  # pragma: no cover — not available outside Fabric/Databricks runtime
    build_dataframe = None  # type: ignore[assignment]
    convert_legacy_spec = None  # type: ignore[assignment]

if TYPE_CHECKING:
    from pyspark.sql import DataFrame
    from spark_quick_start.orchestration.context_manager import LoadContextManager


def _enforce_schema_on_df(
    df: "DataFrame",
    schema_json: dict,
    transformer_name: str,
) -> "DataFrame":
    """Validate a DataFrame against a staging_table_schema JSON dict and reorder columns.

    The schema is treated as a minimum contract: all declared columns must be present
    with compatible types. Extra columns (e.g. SCD meta columns added by the DQF spec)
    are allowed and appended after the declared columns in the returned DataFrame.

    Columns listed in ``Constants.EXCLUDE_COLUMNS`` are stripped before comparison
    and are not included in the returned DataFrame.

    Args:
        df: The DataFrame to validate and reorder.
        schema_json: A ``staging_table_schema`` JSON dict (StructType JSON format).
        transformer_name: Used in error messages.

    Raises:
        TypeError: if ``df`` is missing declared columns or has type mismatches.
    """
    expected = StructType.fromJson(schema_json)
    actual = StructType([
        f for f in df.schema.fields
        if f.name not in Constants.EXCLUDE_COLUMNS
    ])
    _, report = compare_schemas_primitive_ignore_order(actual, expected)
    if report["missing"] or report["type_mismatches"]:
        raise TypeError(
            f"{transformer_name}: DQF output schema mismatch — "
            f"missing={report['missing']}, "
            f"type_mismatches={report['type_mismatches']}"
        )
    declared_names = {f.name for f in expected.fields}
    ordered_cols = [f.name for f in expected.fields if f.name not in Constants.EXCLUDE_COLUMNS]
    extra_cols = [c for c in df.columns if c not in declared_names and c not in Constants.EXCLUDE_COLUMNS]
    return df.select(*ordered_cols, *extra_cols)


class DQFTransformer(SourceTransformer, HWMProvider):
    """Build the initial PipelineState from a DQF spec (no staging notebooks).

    When ``dqf_spec`` is omitted, the transformer reads ``dqf_context`` from
    the LoadContextManager wired in by the pipeline runner at ``.run()`` time.

    Implements HWMProvider — if the DQF spec configures ``hwmColumnName`` on a
    table, ``hwm_before`` / ``hwm_after`` / ``hwm_column`` are populated from
    ``DQFResult.hwm_value`` after ``build_dataframe`` returns. LoadOrchestrator
    picks this up in preference to the SCD transformer's scdEffectiveFrom-based
    watermark.

    Args:
        dqf_spec: Raw DQF spec dict (the ``dqf_context`` block from the load
            context JSON). When None, falls back to ``_ctx_manager.dqf``.
    """

    _ctx_manager: "LoadContextManager | None" = None

    def __init__(self, dqf_spec: dict[str, Any] | None = None) -> None:
        self._dqf_spec = dqf_spec
        self.hwm_before: str | None = None
        self.hwm_after: str | None = None
        self.hwm_column: str | None = None

    def _produce(self, ctx: LoadContext) -> PipelineState:
        if build_dataframe is None:
            raise RuntimeError(
                "fabric_dqf is not installed. "
                "DQFTransformer requires the fabric_dqf package at runtime."
            )
        spec = self._dqf_spec
        if spec is None:
            spec = self._ctx_manager.dqf if self._ctx_manager is not None else {}

        # query_id must be unique per call — fabric_dqf.build_dataframe() documents it
        # as such. runtime_ctx.correlation_id is often shared across every entity in a
        # parallel batch (one correlation_id per pipeline run), so it alone is not
        # safe to use as-is when entities run concurrently.
        query_id = f"{ctx.global_ctx.entity_name}:{ctx.runtime_ctx.correlation_id or uuid.uuid4().hex}"
        result = build_dataframe(
            query_id=query_id,
            spec=convert_legacy_spec(spec),
            spark=self._spark,
        )

        if result.hwm_value:
            self.hwm_column = result.hwm_value.get("hwm_column_name")
            self.hwm_before = result.hwm_value.get("previous_hwm_value")
            self.hwm_after = result.hwm_value.get("new_hwm_value")

        df = result.dataframe
        if ctx.global_ctx.staging_table_schema:
            df = _enforce_schema_on_df(
                df, ctx.global_ctx.staging_table_schema, type(self).__name__,
            )
        return PipelineState(df=df)
