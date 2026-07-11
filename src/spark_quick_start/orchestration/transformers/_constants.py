"""
_constants.py — Application-wide SCD constants for the transformers package.

Extracted so transformer modules can import constants without depending on the
wider orchestration models layer. orchestration/models.py retains its own
Constants class for backwards compatibility with non-transformer callers.
"""
from __future__ import annotations

from typing import Tuple


class Constants:
    """Application-wide constants for SCD load processes."""

    DEFAULT_NUM_PARTITIONS: int = 4
    ANSI_ENABLED: bool = False
    PARALLEL_EXECUTION_ENABLED: int = 0
    NOTEBOOK_TIMEOUT_SECONDS: int = 90

    # SCD flag values
    FLAG_CURRENT: str = "Y"
    FLAG_INACTIVE: str = "N"
    FLAG_DELETED: str = "Y"
    FLAG_NOT_DELETED: str = "N"

    # SCD column name defaults
    COL_ROW_KEY: str = "scdRowKey"
    COL_SOURCE_SYSTEM: str = "scdSourceSystem"
    COL_DELETED_FLAG: str = "scdDeletedFlag"
    COL_CURRENT_FLAG: str = "scdCurrentFlag"
    COL_CORRELATION_ID: str = "scdCorrelationId"
    COL_EFFECTIVE_FROM: str = "scdEffectiveFrom"
    COL_EFFECTIVE_TO: str = "scdEffectiveTo"
    COL_VERSION: str = "scdVersion"
    COL_HASH: str = "scdHash"

    DEFAULT_MAX_TIMESTAMP: str = "2999-12-31 23:59:59.999999"
    HASH_SEPARATOR: str = "~"

    # Technical columns injected by the orchestration layer (excluded from schema comparison)
    EXCLUDE_COLUMNS: Tuple[str, ...] = ("NotebookName",)
