# tests/test_transformer_base.py
from __future__ import annotations

import dataclasses
from pathlib import Path
import sys
from unittest.mock import MagicMock

import pytest

# Ensure local src/ is importable in environments without editable installs.
repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

from spark_quick_start.orchestration.transformers.base import (
    LoadContext, SourceTransformer, ProcessTransformer, _TransformerBase,
)
from spark_quick_start.orchestration.transformers.state import PipelineState
from spark_quick_start.orchestration.models import (
    GlobalContext, StagingContext, SCDContext, RuntimeContext, LoggingContext,
)


def _make_ctx():
    return LoadContext(
        global_ctx=GlobalContext({"entity_name": "E", "source_system": "S",
                                   "target_table_path": "/t", "staging_table_path": "/s",
                                   "catalog": "test_catalog"}),
        staging_ctx=StagingContext({}),
        scd_ctx=SCDContext({"business_key_column": "id"}),
        runtime_ctx=RuntimeContext({"correlation_id": "c1", "pipeline_name": "p1", "application_name": "a1"}),
        logging_ctx=LoggingContext({}),
    )


def test_source_transformer_is_instance_of_base():
    class MySource(SourceTransformer):
        def _produce(self, ctx) -> PipelineState:
            mock_df = MagicMock()
            mock_df.columns = ["id", "scdDeletedFlag"]
            return PipelineState(df=mock_df)

    assert isinstance(MySource(), _TransformerBase)


def test_process_transformer_is_instance_of_base():
    class MyProcess(ProcessTransformer):
        def _run(self, state, ctx) -> PipelineState:
            return state

    assert isinstance(MyProcess(), _TransformerBase)


def test_source_transformer_lifecycle_order():
    calls = []

    class MySource(SourceTransformer):
        def before_run(self, ctx) -> None:
            super().before_run(ctx)
            calls.append("before")

        def _produce(self, ctx) -> PipelineState:
            calls.append("produce")
            mock_df = MagicMock()
            mock_df.columns = ["id", "scdDeletedFlag"]
            return PipelineState(df=mock_df)

        def after_run(self, ctx) -> None:
            super().after_run(ctx)
            calls.append("after")

    t = MySource()
    t.produce(_make_ctx())
    assert calls == ["before", "produce", "after"]


def test_source_transformer_default_hooks_log_transformer_name():
    mock_logger = MagicMock()

    class MySource(SourceTransformer):
        def _produce(self, ctx) -> PipelineState:
            mock_df = MagicMock()
            mock_df.columns = ["id", "scdDeletedFlag"]
            return PipelineState(df=mock_df)

    t = MySource()
    t._logger = mock_logger
    t.produce(_make_ctx())

    calls = mock_logger.info.call_args_list
    assert any(c.kwargs.get("tags", {}).get("event") == "start" and c.kwargs.get("tags", {}).get("transformer") == "MySource" for c in calls)
    assert any(c.kwargs.get("tags", {}).get("event") == "end" and c.kwargs.get("tags", {}).get("transformer") == "MySource" for c in calls)


def test_source_transformer_hooks_silent_without_logger():
    class MySource(SourceTransformer):
        def _produce(self, ctx) -> PipelineState:
            mock_df = MagicMock()
            mock_df.columns = ["id", "scdDeletedFlag"]
            return PipelineState(df=mock_df)

    t = MySource()
    result = t.produce(_make_ctx())
    assert isinstance(result, PipelineState)


def test_load_context_is_frozen():
    ctx = _make_ctx()
    with pytest.raises(dataclasses.FrozenInstanceError):
        ctx.global_ctx = MagicMock()  # type: ignore


def test_source_transformer_is_abstract():
    with pytest.raises(TypeError):
        SourceTransformer()  # type: ignore


def test_process_transformer_is_abstract():
    with pytest.raises(TypeError):
        ProcessTransformer()  # type: ignore


def test_concrete_source_transformer_returns_pipeline_state():
    class MySource(SourceTransformer):
        def _produce(self, ctx) -> PipelineState:
            mock_df = MagicMock()
            mock_df.columns = ["id", "scdDeletedFlag"]
            return PipelineState(df=mock_df)

    t = MySource()
    t._spark = MagicMock()
    t._adapter = MagicMock()
    result = t.produce(_make_ctx())
    assert isinstance(result, PipelineState)


def test_source_transformer_raises_when_business_key_missing():
    class MySource(SourceTransformer):
        def _produce(self, ctx) -> PipelineState:
            mock_df = MagicMock()
            mock_df.columns = ["scdDeletedFlag", "name"]  # business key "id" missing
            return PipelineState(df=mock_df)

    t = MySource()
    t._spark = MagicMock()
    with pytest.raises(ValueError, match="id"):
        t.produce(_make_ctx())


def test_source_transformer_raises_when_deleted_flag_missing():
    class MySource(SourceTransformer):
        def _produce(self, ctx) -> PipelineState:
            mock_df = MagicMock()
            mock_df.columns = ["id", "name"]  # scdDeletedFlag missing
            return PipelineState(df=mock_df)

    t = MySource()
    t._spark = MagicMock()
    with pytest.raises(ValueError, match="scdDeletedFlag"):
        t.produce(_make_ctx())


def test_source_transformer_raises_when_source_system_column_missing_and_required():
    from spark_quick_start.orchestration.models import (
        GlobalContext, StagingContext, SCDContext, RuntimeContext, LoggingContext,
    )
    ctx_with_flag = LoadContext(
        global_ctx=GlobalContext({"entity_name": "E", "source_system": "S",
                                   "target_table_path": "/t", "staging_table_path": "/s",
                                   "catalog": "test_catalog"}),
        staging_ctx=StagingContext({}),
        scd_ctx=SCDContext({"business_key_column": "id", "source_system_from_source": True}),
        runtime_ctx=RuntimeContext({"correlation_id": "c", "pipeline_name": "p", "application_name": "a"}),
        logging_ctx=LoggingContext({}),
    )

    class MySource(SourceTransformer):
        def _produce(self, ctx) -> PipelineState:
            mock_df = MagicMock()
            mock_df.columns = ["id", "scdDeletedFlag", "name"]  # scdSourceSystem missing
            return PipelineState(df=mock_df)

    t = MySource()
    t._spark = MagicMock()
    with pytest.raises(ValueError, match="scdSourceSystem"):
        t.produce(ctx_with_flag)


def test_source_transformer_passes_when_source_system_column_present_and_required():
    from spark_quick_start.orchestration.models import (
        GlobalContext, StagingContext, SCDContext, RuntimeContext, LoggingContext,
    )
    ctx_with_flag = LoadContext(
        global_ctx=GlobalContext({"entity_name": "E", "source_system": "S",
                                   "target_table_path": "/t", "staging_table_path": "/s",
                                   "catalog": "test_catalog"}),
        staging_ctx=StagingContext({}),
        scd_ctx=SCDContext({"business_key_column": "id", "source_system_from_source": True}),
        runtime_ctx=RuntimeContext({"correlation_id": "c", "pipeline_name": "p", "application_name": "a"}),
        logging_ctx=LoggingContext({}),
    )

    class MySource(SourceTransformer):
        def _produce(self, ctx) -> PipelineState:
            mock_df = MagicMock()
            mock_df.columns = ["id", "scdDeletedFlag", "scdSourceSystem", "name"]
            return PipelineState(df=mock_df)

    t = MySource()
    t._spark = MagicMock()
    result = t.produce(ctx_with_flag)
    assert isinstance(result, PipelineState)


def test_source_transformer_no_error_when_source_system_missing_but_not_required():
    class MySource(SourceTransformer):
        def _produce(self, ctx) -> PipelineState:
            mock_df = MagicMock()
            mock_df.columns = ["id", "scdDeletedFlag", "name"]  # no scdSourceSystem
            return PipelineState(df=mock_df)

    t = MySource()
    t._spark = MagicMock()
    result = t.produce(_make_ctx())
    assert isinstance(result, PipelineState)


def test_concrete_process_transformer_returns_pipeline_state():
    class MyProcess(ProcessTransformer):
        def _run(self, state: PipelineState, ctx) -> PipelineState:
            return state.with_df(MagicMock())

    t = MyProcess()
    state = PipelineState(df=MagicMock())
    result = t(state, _make_ctx())
    assert isinstance(result, PipelineState)


def test_process_transformer_lifecycle_order():
    calls = []

    class MyProcess(ProcessTransformer):
        def before_run(self, state: PipelineState, ctx) -> None:
            super().before_run(state, ctx)
            calls.append("before")

        def _run(self, state: PipelineState, ctx) -> PipelineState:
            calls.append("run")
            return state

        def after_run(self, state: PipelineState, ctx) -> None:
            super().after_run(state, ctx)
            calls.append("after")

    t = MyProcess()
    state = PipelineState(df=MagicMock())
    t(state, _make_ctx())
    assert calls == ["before", "run", "after"]


def test_process_transformer_default_hooks_log_transformer_name():
    mock_logger = MagicMock()

    class MyProcess(ProcessTransformer):
        def _run(self, state: PipelineState, ctx) -> PipelineState:
            return state

    t = MyProcess()
    t._logger = mock_logger
    state = PipelineState(df=MagicMock())
    t(state, _make_ctx())

    calls = [str(c) for c in mock_logger.info.call_args_list]
    assert any("MyProcess" in c and "start" in c for c in calls)
    assert any("MyProcess" in c and "end" in c for c in calls)


def test_process_transformer_hooks_silent_without_logger():
    class MyProcess(ProcessTransformer):
        def _run(self, state: PipelineState, ctx) -> PipelineState:
            return state

    t = MyProcess()  # _logger is None by default
    state = PipelineState(df=MagicMock())
    result = t(state, _make_ctx())
    assert result is state


def test_process_transformer_after_run_receives_result_state():
    seen = {}

    class MyProcess(ProcessTransformer):
        def _run(self, state: PipelineState, ctx) -> PipelineState:
            return state.with_df(MagicMock())

        def after_run(self, state: PipelineState, ctx) -> None:
            seen["state"] = state

    t = MyProcess()
    original = PipelineState(df=MagicMock())
    result = t(original, _make_ctx())
    assert seen["state"] is result
