"""
orchestrator_logger.py — OrchestratorLogger: injectable logging wrapper.

Contains: OrchestratorLogger — wraps a spark_logging LogSession or falls
    back to a plain logging.Logger. One instance per LoadOrchestrator run.
Does NOT contain: platform-specific imports, Spark logic, or any import
    from fabric_load_orchestration.

Usage (with plain logger, e.g. in tests)::

    from spark_quick_start.logger import OrchestratorLogger

    logger = OrchestratorLogger(name="test_pipeline", level="DEBUG")
    logger.info("starting")
    logs_json = logger.finalize(success=True)  # returns ""

Usage (from logging context in production)::

    logger = OrchestratorLogger.from_logging_context(
        logging_context, correlation_id, adapter
    )

Verbose mode::

    # Non-verbose (default): only pipeline start/end, merge stats, errors.
    logger = OrchestratorLogger(name="pipeline", verbose=False)

    # Verbose: every diagnostic message is emitted.
    logger = OrchestratorLogger(name="pipeline", verbose=True)

    # Always-on regardless of verbose setting:
    logger.info("SCD2 merge completed", important=True, metrics=[...])
"""
from __future__ import annotations

import logging
import sys
from typing import Any, Dict, List, Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from spark_quick_start.orchestration.context_manager import LoggingContext
    from spark_quick_start.adapters.platform_adapter import PlatformAdapter


# ---------------------------------------------------------------------------
# Verbose-filter heuristic
# ---------------------------------------------------------------------------

_ALWAYS_ON_SUBSTRINGS: frozenset = frozenset({
    "started",
    "complete",
    "completed",
    "failed",
    "all staging phases",
    "staging summary",
    "staging complete",
    "merge stats",
    "hwm_before",
    "hwm_after",
    "branch a",
    "branch b",
    "loadorchestrator.run()",
    "mode:",       # "Executing N staging phase(s) — mode: SEQUENTIAL"
    "starting",    # "Starting staging: nb_name"
})

_VERBOSE_ONLY_SUBSTRINGS: frozenset = frozenset({
    "target table loaded",
    "staged data loaded",
    "merge candidates registered",
    "pre-merge version",
    "prepared stage",
    "executing stage ",    # trailing space avoids match on "executing N staging phase"
    "batch ",
    "max concurrent notebooks",
    "no schema validation configured",
    "logsession started",
    "execution_stage",     # Spark runtime JSON blob from log_runtime()
    "to insert:",          # intermediate merge prep counts
    "creating target table",
    "detecting scd",
    "source records:",
})


def _is_verbose_only(
    msg: str,
    *,
    tags: Optional[Dict[str, str]] = None,
    metrics: Optional[List[Dict[str, Any]]] = None,
) -> bool:
    """Return True if *msg* should be suppressed in non-verbose mode.

    Classification rules (evaluated in order):
    1. Any call with ``metrics`` is always-on — numeric outcomes are never noise.
    2. If the lowercased message contains a substring from ``_ALWAYS_ON_SUBSTRINGS``
       → False (emit regardless of verbose setting).
    3. If the lowercased message contains a substring from ``_VERBOSE_ONLY_SUBSTRINGS``
       → True (suppress in non-verbose mode).
    4. Unknown messages default to always-on (False) — fail-open.

    Args:
        msg: The log message string.
        tags: Optional per-call tag dict (unused in classification currently).
        metrics: Optional list of metric dicts. Any non-empty list → False.

    Returns:
        True if the message is verbose-only (should be filtered when verbose=False).
    """
    if metrics:
        return False
    low = msg.lower()
    if any(s in low for s in _ALWAYS_ON_SUBSTRINGS):
        return False
    if any(s in low for s in _VERBOSE_ONLY_SUBSTRINGS):
        return True
    return False   # safe default: log unknown messages


class OrchestratorLogger:
    """Structured logging wrapper for LoadOrchestrator.

    Wraps a LogSession from spark_logging (when available) with a consistent
    interface usable by all orchestration modules. Falls back to a plain
    logging.Logger when no LogSession is available (local/test mode).

    One instance is created per LoadOrchestrator.run() call. It is injected
    into pipeline functions via parameter — it is NOT a global singleton.

    Args:
        name: Logger name / prefix (e.g. pipeline name or entity name).
        level: Python logging level string (``"INFO"``, ``"DEBUG"``, etc.)
            or int.
        correlation_id: Pipeline run identifier attached to every log record.
        notebook_name: Name of the calling notebook (for log context).
        pipeline_name: Pipeline name (for log context).
        log_session: Pre-constructed LogSession from spark_logging.
            When ``None``, a plain logging.Logger is used as fallback.
        verbose: When ``True``, all messages are emitted. When ``False``
            (default), low-signal diagnostic messages are suppressed and only
            always-on events (pipeline start/end, merge stats, errors) are
            logged. ``debug()`` messages are always suppressed when
            ``verbose=False``.
    """

    def __init__(
        self,
        name: str = "orchestrator",
        level: Any = "INFO",
        *,
        correlation_id: Optional[str] = None,
        notebook_name: Optional[str] = None,
        pipeline_name: Optional[str] = None,
        log_session: Optional[Any] = None,
        verbose: bool = False,
    ) -> None:
        self._name = name
        self._log_session = log_session
        self._correlation_id = correlation_id
        self._notebook_name = notebook_name
        self._pipeline_name = pipeline_name
        self._verbose = verbose

        # Plain-logger fallback — used when no LogSession is injected.
        self._plain_logger = logging.getLogger(name)
        if isinstance(level, str):
            self._plain_logger.setLevel(getattr(logging, level.upper(), logging.INFO))
        else:
            self._plain_logger.setLevel(level)
        if not self._plain_logger.handlers:
            self._plain_logger.addHandler(logging.StreamHandler(sys.stdout))

    @classmethod
    def from_logging_context(
        cls,
        logging_context: "LoggingContext",
        correlation_id: str,
        adapter: "PlatformAdapter",
    ) -> "OrchestratorLogger":
        """Factory: build an OrchestratorLogger from a parsed LoggingContext.

        Calls ``adapter.get_log_persistence_adapter()`` to obtain a log
        persistence adapter. When the adapter returns ``None`` (local/test
        mode), falls back to a plain logger.

        If ``spark_logging`` is available and the persistence adapter is
        non-None, initialises a LogSession via ``init_logs`` and wraps it.
        Otherwise constructs a plain-logger OrchestratorLogger.

        Args:
            logging_context: Parsed LoggingContext with level, name, and
                optional log_file_dir.
            correlation_id: Correlation ID for this run.
            adapter: Platform adapter; its get_log_persistence_adapter()
                is called to resolve log persistence.

        Returns:
            Configured OrchestratorLogger.
        """
        name = logging_context.log_file_name or "orchestrator"
        level = logging_context.logging_level or "INFO"
        log_dir = logging_context.log_file_dir or ""
        log_session = None

        persistence = adapter.get_log_persistence_adapter()
        if persistence is not None:
            # Override the platform persistence adapter when log_file_dir is a
            # locally-mounted path.  On Databricks:
            #   /Volumes/...   — Unity Catalog Volumes, mounted as local FS
            #   /dbfs/...      — DBFS FUSE mount, also local FS
            #   /tmp/..., etc. — ephemeral local paths
            # These are all accessible via pathlib without dbutils, so
            # LocalFilePersistenceAdapter is the correct (and Serverless-safe)
            # choice.  URI-scheme paths (dbfs:/, abfss://, Files/...) continue
            # to use the platform adapter returned by the caller.
            if log_dir.startswith("/"):
                from spark_quick_start.spark_logging import LocalFilePersistenceAdapter  # type: ignore
                persistence = LocalFilePersistenceAdapter()

            try:
                # Create a LogSession directly instead of using init_logs().
                # init_logs() manages a module-level _CURRENT singleton — if the
                # Fabric/Databricks kernel stays alive between pipeline runs, it
                # returns the same stale session (with the date from the kernel's
                # first start) rather than creating a fresh one for this run.
                # Constructing LogSession directly guarantees a fresh session
                # with a new timestamp for every LoadOrchestrator.run() call.
                from spark_quick_start.spark_logging import LogSession  # type: ignore
                log_session = LogSession(
                    lakehouse_dir=log_dir or "Files/Logs",
                    name_prefix=name,
                    level=level,
                    adapter=persistence,
                    capture_spark=False,
                    capture_stdout=True,
                    always_persist=True,
                    in_memory=False,
                    correlation_id=correlation_id,
                    # Strip fields that are redundant with the payload root / meta block.
                    strip_fields=frozenset({"run_id", "correlation_id", "name"}),
                ).start()
            except Exception:
                log_session = None

        return cls(
            name=name,
            level=level,
            correlation_id=correlation_id,
            log_session=log_session,
            verbose=logging_context.verbose,
        )

    # ── Logging interface ────────────────────────────────────────────────────

    def debug(
        self,
        msg: str,
        *,
        tags: Optional[Dict[str, str]] = None,
        metrics: Optional[List[Dict[str, Any]]] = None,
        **kwargs: Any,
    ) -> None:
        """Log at DEBUG level.

        Suppressed entirely when ``verbose=False`` — DEBUG messages are by
        definition low-signal diagnostics. No heuristic call is made.

        Args:
            msg: Log message.
            tags: Optional key/value pairs attached to this entry.
            metrics: Optional list of ``{"metricName": str, "metricValue": number}``
                dicts attached to this entry.
        """
        if not self._verbose:
            return
        extra: Dict[str, Any] = {}
        if tags is not None:
            extra["tags"] = tags
        if metrics is not None:
            extra["metrics"] = metrics
        if self._log_session is not None:
            try:
                self._log_session.debug(msg, extra=extra or None, **kwargs)
                return
            except Exception:
                pass
        self._plain_logger.debug(msg)

    def info(
        self,
        msg: str,
        *,
        tags: Optional[Dict[str, str]] = None,
        metrics: Optional[List[Dict[str, Any]]] = None,
        important: bool = False,
        **kwargs: Any,
    ) -> None:
        """Log at INFO level with optional verbose filtering.

        When ``verbose=False`` and ``important=False``, the message is passed
        through ``_is_verbose_only()``. If the heuristic classifies it as
        verbose-only, the message is silently dropped. The heuristic is
        fail-open: any unexpected exception causes the message to be emitted.

        Use ``important=True`` to unconditionally emit a message regardless of
        the ``verbose`` setting — intended for definitively always-on call sites
        such as pipeline start/end and merge stats with numeric counts.

        Args:
            msg: Log message.
            tags: Optional key/value pairs attached to this entry.
            metrics: Optional list of ``{"metricName": str, "metricValue": number}``
                dicts. Any non-empty list also short-circuits the verbose filter.
            important: When ``True``, bypasses the verbose filter unconditionally.
        """
        if not important:
            try:
                if not self._verbose and _is_verbose_only(msg, tags=tags, metrics=metrics):
                    return
            except Exception:
                pass  # fail-open: heuristic crash → log the message
        extra: Dict[str, Any] = {}
        if tags is not None:
            extra["tags"] = tags
        if metrics is not None:
            extra["metrics"] = metrics
        if self._log_session is not None:
            try:
                self._log_session.info(msg, extra=extra or None, **kwargs)
                return
            except Exception:
                pass
        self._plain_logger.info(msg)

    def warning(
        self,
        msg: str,
        *,
        tags: Optional[Dict[str, str]] = None,
        metrics: Optional[List[Dict[str, Any]]] = None,
        **kwargs: Any,
    ) -> None:
        """Log at WARNING level — always emitted regardless of verbose setting.

        Args:
            msg: Log message.
            tags: Optional key/value pairs attached to this entry.
            metrics: Optional list of metric dicts attached to this entry.
        """
        extra: Dict[str, Any] = {}
        if tags is not None:
            extra["tags"] = tags
        if metrics is not None:
            extra["metrics"] = metrics
        if self._log_session is not None:
            try:
                self._log_session.warning(msg, extra=extra or None, **kwargs)
                return
            except Exception:
                pass
        self._plain_logger.warning(msg)

    def error(
        self,
        msg: str,
        *,
        tags: Optional[Dict[str, str]] = None,
        metrics: Optional[List[Dict[str, Any]]] = None,
        **kwargs: Any,
    ) -> None:
        """Log at ERROR level — always emitted regardless of verbose setting.

        Args:
            msg: Log message.
            tags: Optional key/value pairs attached to this entry.
            metrics: Optional list of metric dicts attached to this entry.
        """
        extra: Dict[str, Any] = {}
        if tags is not None:
            extra["tags"] = tags
        if metrics is not None:
            extra["metrics"] = metrics
        if self._log_session is not None:
            try:
                self._log_session.error(msg, extra=extra or None, **kwargs)
                return
            except Exception:
                pass
        self._plain_logger.error(msg)

    def finalize(self, success: bool = True) -> str:
        """Finalize the underlying LogSession and return the log JSON string.

        Wraps the LogSession finalize call in try/except — a log persistence
        failure must never mask a pipeline failure.

        Args:
            success: Whether the pipeline run completed without error.

        Returns:
            JSON string of captured logs, or ``""`` when backed by a plain
            logger (no LogSession active).
        """
        if self._log_session is None:
            return ""
        try:
            # Call finalize() directly on the session we own — bypasses the
            # spark_logging global singleton (finalize_logs / get_logs_json)
            # which would operate on _CURRENT and could return stale data.
            logs_json: str = self._log_session.finalize(success=success)
            return logs_json or ""
        except Exception as exc:
            logging.getLogger(__name__).warning(
                f"OrchestratorLogger.finalize failed — logs may be incomplete: {exc}"
            )
            return ""
