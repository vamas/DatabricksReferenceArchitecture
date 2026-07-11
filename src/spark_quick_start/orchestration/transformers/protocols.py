"""
protocols.py — Structural protocols for optional transformer capabilities.

Transformers that implement these protocols are discovered by LoadOrchestrator
at the end of a pipeline run. No registration is required — implement the
attributes and the orchestrator will pick them up automatically.
"""
from __future__ import annotations

from typing import Optional, Protocol, runtime_checkable


@runtime_checkable
class HWMProvider(Protocol):
    """Transformer that reports high-watermark values to the orchestrator.

    Implement this on any transformer that knows the HWM for a pipeline run.
    LoadOrchestrator scans all registered transformers after the pipeline
    completes and uses the first one whose ``hwm_after`` is not None.

    Priority is determined by transformer registration order — transformers
    registered earlier take precedence. DQF source transformers are registered
    before SCD merge transformers, so DQF naturally wins when both provide a value.

    Example::

        class MyCustomTransformer(SourceTransformer, HWMProvider):
            hwm_before: str | None = None
            hwm_after:  str | None = None
            hwm_column: str | None = None

            def _produce(self, ctx) -> PipelineState:
                self.hwm_before = ...
                self.hwm_after  = ...
                self.hwm_column = "my_date_column"
                ...
    """
    hwm_before: Optional[str]
    hwm_after: Optional[str]
    hwm_column: Optional[str]
