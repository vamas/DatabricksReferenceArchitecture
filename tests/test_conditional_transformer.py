"""Tests for ConditionalTransformer and LoadOrchestrator.add_if."""
from __future__ import annotations

from pathlib import Path
import sys
from unittest.mock import MagicMock, patch

import pytest

# Ensure local src/ is importable in environments without editable installs.
repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

from spark_quick_start.orchestration.transformers.conditional import ConditionalTransformer
from spark_quick_start.orchestration.transformers.base import LoadContext, ProcessTransformer
from spark_quick_start.orchestration.transformers.state import PipelineState
from spark_quick_start.orchestration.models import (
    GlobalContext, LoggingContext, RuntimeContext, SCDContext, StagingContext,
)


def _ctx(load_type: str = "Full") -> LoadContext:
    return LoadContext(
        global_ctx=GlobalContext({
            "entity_name": "Customer", "source_system": "SYS",
            "target_table_path": "/tmp/t", "staging_table_path": "/tmp/s",
            "catalog": "test_catalog",
        }),
        staging_ctx=StagingContext({}),
        scd_ctx=SCDContext({"business_key_column": "id", "scd_type": "scd2", "load_type": load_type}),
        runtime_ctx=RuntimeContext({"correlation_id": "c", "pipeline_name": "p", "application_name": "a"}),
        logging_ctx=LoggingContext({}),
    )


def _state() -> PipelineState:
    return PipelineState(df=MagicMock(), frames={})


def _inner() -> ProcessTransformer:
    inner = MagicMock(spec=ProcessTransformer)
    inner._spark = None
    inner._adapter = None
    inner._logger = None
    return inner


# ── predicate=True ────────────────────────────────────────────────────────────

def test_predicate_true_calls_inner():
    inner = _inner()
    state = _state()
    new_state = _state()
    inner.return_value = new_state
    ctx = _ctx()

    ct = ConditionalTransformer(predicate=lambda _: True, transformer=inner)
    ct._spark = ct._adapter = ct._logger = None
    result = ct(state, ctx)

    inner.assert_called_once_with(state, ctx)
    assert result is new_state


def test_bool_true_predicate_calls_inner():
    inner = _inner()
    state = _state()
    inner.return_value = _state()

    ct = ConditionalTransformer(predicate=True, transformer=inner)
    ct._spark = ct._adapter = ct._logger = None
    ct(state, _ctx())

    inner.assert_called_once()


# ── predicate=False ───────────────────────────────────────────────────────────

def test_predicate_false_returns_passthrough():
    inner = _inner()
    state = _state()

    ct = ConditionalTransformer(predicate=lambda _: False, transformer=inner)
    ct._spark = ct._adapter = ct._logger = None
    result = ct(state, _ctx())

    inner.assert_not_called()
    assert result is state


def test_bool_false_predicate_skips_inner():
    inner = _inner()
    state = _state()

    ct = ConditionalTransformer(predicate=False, transformer=inner)
    ct._spark = ct._adapter = ct._logger = None
    ct(state, _ctx())

    inner.assert_not_called()


def test_predicate_false_emits_skip_log():
    inner = _inner()
    logger = MagicMock()

    ct = ConditionalTransformer(predicate=False, transformer=inner, label="my-step")
    ct._spark = ct._adapter = None
    ct._logger = logger
    ct(_state(), _ctx())

    logger.log.assert_called_once()
    assert "my-step" in logger.log.call_args[0][0]
    assert "False" in logger.log.call_args[0][0]


def test_predicate_false_no_error_when_logger_none():
    inner = _inner()

    ct = ConditionalTransformer(predicate=False, transformer=inner)
    ct._spark = ct._adapter = ct._logger = None
    ct(_state(), _ctx())  # must not raise


# ── LoadContext-based predicate ───────────────────────────────────────────────

def test_predicate_receives_load_context():
    received = []
    inner = _inner()
    inner.return_value = _state()

    def pred(ctx: LoadContext) -> bool:
        received.append(ctx)
        return True

    ct = ConditionalTransformer(predicate=pred, transformer=inner)
    ct._spark = ct._adapter = ct._logger = None
    ctx = _ctx(load_type="Incremental")
    ct(_state(), ctx)

    assert len(received) == 1
    assert received[0] is ctx


def test_predicate_skips_on_full_load_type():
    inner = _inner()
    state = _state()

    ct = ConditionalTransformer(
        predicate=lambda ctx: ctx.scd_ctx.load_type == "Incremental",
        transformer=inner,
    )
    ct._spark = ct._adapter = ct._logger = None
    result = ct(state, _ctx(load_type="Full"))

    inner.assert_not_called()
    assert result is state


def test_predicate_runs_on_incremental_load_type():
    inner = _inner()
    inner.return_value = _state()

    ct = ConditionalTransformer(
        predicate=lambda ctx: ctx.scd_ctx.load_type == "Incremental",
        transformer=inner,
    )
    ct._spark = ct._adapter = ct._logger = None
    ct(_state(), _ctx(load_type="Incremental"))

    inner.assert_called_once()


# ── services forwarded ────────────────────────────────────────────────────────

def test_services_forwarded_to_inner_when_predicate_true():
    inner = _inner()
    inner.return_value = _state()
    spark = MagicMock()
    adapter = MagicMock()
    logger = MagicMock()

    ct = ConditionalTransformer(predicate=True, transformer=inner)
    ct._spark = spark
    ct._adapter = adapter
    ct._logger = logger
    ct(_state(), _ctx())

    assert inner._spark is spark
    assert inner._adapter is adapter
    assert inner._logger is logger


def test_services_forwarded_to_inner_even_when_predicate_false():
    inner = _inner()
    spark = MagicMock()

    ct = ConditionalTransformer(predicate=False, transformer=inner)
    ct._spark = spark
    ct._adapter = ct._logger = None
    ct(_state(), _ctx())

    assert inner._spark is spark


# ── error cases ───────────────────────────────────────────────────────────────

def test_predicate_raises_wraps_as_runtime_error():
    inner = _inner()

    def bad_pred(ctx):
        raise ValueError("boom")

    ct = ConditionalTransformer(predicate=bad_pred, transformer=inner)
    ct._spark = ct._adapter = ct._logger = None

    with pytest.raises(RuntimeError, match="boom"):
        ct(_state(), _ctx())


def test_predicate_raises_includes_inner_name_in_message():
    class MyTransformer(ProcessTransformer):
        def _run(self, state, ctx): ...

    ct = ConditionalTransformer(predicate=lambda _: (_ for _ in ()).throw(ValueError("oops")), transformer=MyTransformer())
    ct._spark = ct._adapter = ct._logger = None

    with pytest.raises(RuntimeError) as exc_info:
        ct(_state(), _ctx())
    assert "MyTransformer" in str(exc_info.value)


def test_wrong_predicate_type_raises_type_error():
    with pytest.raises(TypeError, match="predicate must be bool or Callable"):
        ConditionalTransformer(predicate="yes", transformer=_inner())


# ── label and __repr__ ────────────────────────────────────────────────────────

def test_repr_with_label():
    ct = ConditionalTransformer(predicate=True, transformer=_inner(), label="my-label")
    assert repr(ct) == "ConditionalTransformer(my-label)"


def test_repr_without_label_uses_inner_class_name():
    class FancyTransformer(ProcessTransformer):
        def _run(self, state, ctx): ...

    ct = ConditionalTransformer(predicate=True, transformer=FancyTransformer())
    assert repr(ct) == "ConditionalTransformer(FancyTransformer)"


def test_label_used_in_skip_log_not_class_name():
    class FancyTransformer(ProcessTransformer):
        def _run(self, state, ctx): ...

    logger = MagicMock()
    ct = ConditionalTransformer(predicate=False, transformer=FancyTransformer(), label="my-step")
    ct._spark = ct._adapter = None
    ct._logger = logger
    ct(_state(), _ctx())

    msg = logger.log.call_args[0][0]
    assert "my-step" in msg
    assert "FancyTransformer" not in msg


# ── add_if on LoadOrchestrator ────────────────────────────────────────────────

def test_add_if_produces_conditional_transformer():
    from spark_quick_start.orchestration.orchestrator import LoadOrchestrator
    orch = LoadOrchestrator.__new__(LoadOrchestrator)
    orch._transformers = []

    inner = _inner()
    orch.add_if(True, inner, label="test-step")

    assert len(orch._transformers) == 1
    ct = orch._transformers[0]
    assert isinstance(ct, ConditionalTransformer)
    assert ct._label == "test-step"
    assert ct._transformer is inner


def test_add_if_without_label():
    from spark_quick_start.orchestration.orchestrator import LoadOrchestrator
    orch = LoadOrchestrator.__new__(LoadOrchestrator)
    orch._transformers = []

    inner = _inner()
    orch.add_if(False, inner)

    ct = orch._transformers[0]
    assert isinstance(ct, ConditionalTransformer)
    assert ct._label is None


# ── _unwrap for SCD metric harvesting ────────────────────────────────────────

def test_unwrap_finds_wrapped_scd_transformer():
    from spark_quick_start.orchestration.transformers.native_scd import NativeSCDMergeTransformer
    from spark_quick_start.orchestration.transformers.conditional import ConditionalTransformer

    scd = NativeSCDMergeTransformer()
    wrapper = ConditionalTransformer(predicate=True, transformer=scd)

    def _unwrap(t):
        return t._transformer if isinstance(t, ConditionalTransformer) else t

    assert _unwrap(wrapper) is scd
    assert _unwrap(scd) is scd


def test_unwrap_non_conditional_is_identity():
    from spark_quick_start.orchestration.transformers.native_scd import NativeSCDMergeTransformer
    from spark_quick_start.orchestration.transformers.conditional import ConditionalTransformer

    scd = NativeSCDMergeTransformer()

    def _unwrap(t):
        return t._transformer if isinstance(t, ConditionalTransformer) else t

    assert _unwrap(scd) is scd
