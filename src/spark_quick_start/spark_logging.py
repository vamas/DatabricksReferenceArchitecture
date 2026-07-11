"""Backward-compatible logging module alias.

This shim preserves legacy imports like:

    from spark_quick_start.spark_logging import init_logs

The implementation lives in ``spark_quick_start.orchestration_logging``.
"""

from spark_quick_start.orchestration_logging import *  # noqa: F401,F403
