"""
_pipeline.py — Delta I/O and SCD merge functions for transformer use.

This module re-exports the pipeline functions that transformers need from
orchestration/load_pipeline.py. Transformers import from here rather than
from orchestration.load_pipeline directly, keeping the transformers package
self-contained at the import level.

orchestration/load_pipeline.py is the implementation home; this module is the
controlled coupling point. External callers (orchestrator.py, staging_pipeline.py)
continue to import from orchestration.load_pipeline unchanged.
"""
from __future__ import annotations

from spark_quick_start.orchestration.load_pipeline import (
    capture_merge_statistics,
    execute_scd_append,
    execute_scd_merge,
    get_high_watermark,
    load_staged_dataframe,
    load_target_dataframe,
    validate_and_merge_staging_tables,
)

__all__ = [
    "capture_merge_statistics",
    "execute_scd_append",
    "execute_scd_merge",
    "get_high_watermark",
    "load_staged_dataframe",
    "load_target_dataframe",
    "validate_and_merge_staging_tables",
]
