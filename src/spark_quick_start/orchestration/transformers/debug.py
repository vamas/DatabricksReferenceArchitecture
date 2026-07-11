"""debug.py — DebugTransformer: pass-through that pretty-prints PipelineState samples."""
from __future__ import annotations

import sys
from typing import TYPE_CHECKING

from spark_quick_start.orchestration.transformers.base import ProcessTransformer

if TYPE_CHECKING:
    from pyspark.sql import DataFrame
    from spark_quick_start.orchestration.transformers.base import LoadContext
    from spark_quick_start.orchestration.transformers.state import PipelineState


class DebugTransformer(ProcessTransformer):
    """Pass-through transformer that pretty-prints a sample of PipelineState for debugging.

    Insert at any pipeline position to inspect the primary DataFrame and optional
    named frames. Renders output as Markdown tables, readable in Fabric/Databricks
    notebooks and plain terminals alike.

    Never aborts the pipeline: all exceptions inside _emit are caught and demoted
    to warnings. The original state is always returned unchanged.

    Zero-cost when enabled=False: __call__ returns immediately without touching Spark.

    Args:
        label: Human-readable name for this checkpoint (printed as a header).
        n: Number of rows to show. 0 = schema only (no rows emitted).
        frames: Names of state.frames entries to also inspect after state.df.
        show_schema: When True, emit a Markdown schema table before the data rows.
        truncate: Maximum character width per cell value. 0 = unlimited.
        enabled: When False, __call__ is a pure no-op with no Spark calls.

    Example::

        pipeline = (
            default_pipeline(ctx_json, spark)
            .add(StagingTransformer())
            .add(DebugTransformer("after staging", n=10))
            .add(TargetTableTransformer())
            .add(NativeSCDMergeTransformer())
        )
    """

    def __init__(
        self,
        label: str = "",
        *,
        n: int = 20,
        frames: list[str] | None = None,
        show_schema: bool = True,
        truncate: int = 80,
        enabled: bool = True,
    ) -> None:
        self._label = label
        self._n = n
        self._frames = list(frames) if frames else []
        self._show_schema = show_schema
        self._truncate = truncate
        self._enabled = enabled

    def _run(self, state: PipelineState, ctx: LoadContext) -> PipelineState:
        if not self._enabled:
            return state
        try:
            self._emit(state, ctx)
        except Exception as exc:  # noqa: BLE001
            self._warn(f"DebugTransformer raised during output — pipeline continues. {exc!r}")
        return state

    def _emit(self, state: PipelineState, ctx: LoadContext) -> None:
        self._output(self._format_header(self._label or "DebugTransformer"))
        self._emit_df("df (primary)", state.df)
        for name in self._frames:
            if name in state.frames:
                self._emit_df(f'frames["{name}"]', state.frames[name])
            else:
                self._output(
                    f'> ⚠️ frame `"{name}"` not found in state.frames. '
                    f"Available: `{list(state.frames)}`"
                )

    def _emit_df(self, title: str, df: DataFrame) -> None:
        total = df.count()
        shown = min(self._n, total) if self._n > 0 else 0
        self._output(f"\n### {title}\n")
        self._output(f"**Rows:** {total} total, showing {shown}")

        if self._show_schema:
            self._output(self._schema_table(df))

        if self._n > 0:
            rows = df.limit(self._n).collect()
            self._output(self._data_table(df.columns, rows))

    def _schema_table(self, df: DataFrame) -> str:
        fields = df.schema.fields
        rows = [(f.name, str(f.dataType.simpleString()), str(f.nullable)) for f in fields]
        return "\n**Schema:**\n" + self._md_table(["column", "type", "nullable"], rows)

    def _data_table(self, columns: list[str], rows: list) -> str:
        str_rows = [
            [self._cell(str(row[col])) for col in columns]
            for row in rows
        ]
        return "\n" + self._md_table(columns, str_rows)

    def _cell(self, value: str) -> str:
        # Escape pipes so they don't break Markdown table columns
        escaped = value.replace("|", "\\|").replace("\n", " ")
        if self._truncate and len(escaped) > self._truncate:
            return escaped[: self._truncate] + "…"
        return escaped

    @staticmethod
    def _md_table(headers: list[str], rows: list[list[str]]) -> str:
        col_widths = [max(len(h), *(len(r[i]) for r in rows), 1) for i, h in enumerate(headers)] if rows else [len(h) for h in headers]
        sep = "| " + " | ".join("-" * w for w in col_widths) + " |"
        header_row = "| " + " | ".join(h.ljust(w) for h, w in zip(headers, col_widths)) + " |"
        data_rows = [
            "| " + " | ".join(cell.ljust(w) for cell, w in zip(row, col_widths)) + " |"
            for row in rows
        ]
        return "\n".join([header_row, sep, *data_rows])

    def _output(self, text: str) -> None:
        print(text)

    def _warn(self, message: str) -> None:
        if self._logger is not None:
            self._logger.warning(message)
        else:
            print(f"[DebugTransformer] WARNING: {message}", file=sys.stderr)

    @staticmethod
    def _format_header(label: str) -> str:
        return f"\n## 🔍 DEBUG CHECKPOINT: {label}\n"
