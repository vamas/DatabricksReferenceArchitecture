"""
delta_utils.py — Delta Lake write/delete helpers with retry logic.

Contains: run_with_delta_retry, delete_staging_data, write_staging_data.
Does NOT contain: platform-specific code, SCD logic, merge operations,
    or any import from spark_load_orchestration.
"""
from __future__ import annotations

import random
import time
from typing import Any, Callable

from pyspark.sql import DataFrame

from spark_quick_start.adapters.platform_adapter import PlatformAdapter, _is_uc_name


def run_with_delta_retry(op: Callable, max_attempts: int = 6, base_sleep: float = 1.5) -> Any:
    """Execute ``op()`` with exponential-backoff retry on Delta concurrent-append conflicts.

    Non-conflict exceptions are re-raised immediately.  On conflict, waits
    ``base_sleep * 2^(attempt-1) + jitter`` seconds before retrying.
    """
    for attempt in range(1, max_attempts + 1):
        try:
            return op()
        except Exception as exc:
            msg = str(exc)
            is_conflict = "DELTA_CONCURRENT_APPEND" in msg or "ConcurrentAppendException" in msg
            if not is_conflict or attempt == max_attempts:
                raise
            sleep_s = base_sleep * (2 ** (attempt - 1)) + random.random()
            time.sleep(sleep_s)


def delete_staging_data(path: str, adapter: PlatformAdapter, logger: Any) -> None:
    """Delete a staging Delta table path or skip for a UC table (best-effort).

    For absolute filesystem paths, delegates to ``adapter.delete_path()``.
    For Unity Catalog three-part names (``catalog.schema.table``), the path
    cannot be deleted via filesystem APIs — the subsequent overwrite write
    in ``write_staging_data`` handles cleanup, so this is a documented no-op.

    Args:
        path: Absolute Delta path or Unity Catalog three-part name.
        adapter: Platform adapter used for filesystem deletion (path-based only).
        logger: Logger instance.
    """
    if _is_uc_name(path):
        logger.info(
            f"Staging table is a Unity Catalog name — skipping pre-delete "
            f"(write_staging_data will overwrite): {path}"
        )
        return
    try:
        adapter.delete_path(path)
        logger.info(f"Deleted staging table: {path}")
    except Exception:
        logger.info(f"Staging table does not exist yet, will be created: {path}")


def write_staging_data(
    df: DataFrame,
    path: str,
    adapter: PlatformAdapter,
    logger: Any,
    serverless: bool = False,
) -> int:
    """Write a staging DataFrame to a Delta location in overwrite mode.

    Delegates UC-vs-path routing to ``adapter.write_delta_overwrite()``.

    On Spark Connect (Databricks serverless), ``.save()`` only accepts absolute
    filesystem paths. The adapter's ``write_delta_overwrite`` default impl routes
    UC names to ``.saveAsTable()`` which works correctly on Serverless.

    Args:
        df: DataFrame to write.
        path: Absolute Delta path or Unity Catalog three-part name.
        adapter: Platform adapter that handles UC/path routing.
        logger: Logger instance.
        serverless: When False (default), caches the DataFrame to avoid scanning the
            plan twice (write + count). When True, skips caching — required for
            Databricks Serverless / Spark Connect which does not support PERSIST TABLE.

    Returns:
        Number of rows written.
    """
    if not serverless:
        df = df.cache()

    try:
        adapter.write_delta_overwrite(df, path)
        row_count = df.count()
        logger.info(f"Written {row_count} rows to: {path}")
        return row_count
    finally:
        if not serverless:
            df.unpersist()
