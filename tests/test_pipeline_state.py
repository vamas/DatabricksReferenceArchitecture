# tests/test_pipeline_state.py
from __future__ import annotations

from pathlib import Path
import sys
from unittest.mock import MagicMock

# Ensure local src/ is importable in environments without editable installs.
repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

from spark_quick_start.orchestration.transformers.state import PipelineState


def _df():
    return MagicMock()


def test_pipeline_state_holds_df():
    df = _df()
    state = PipelineState(df=df)
    assert state.df is df


def test_pipeline_state_frames_default_empty():
    state = PipelineState(df=_df())
    assert state.frames == {}


def test_with_df_replaces_primary():
    old_df = _df()
    new_df = _df()
    state = PipelineState(df=old_df)
    next_state = state.with_df(new_df)
    assert next_state.df is new_df


def test_with_df_preserves_frames():
    target = _df()
    state = PipelineState(df=_df(), frames={"target": target})
    next_state = state.with_df(_df())
    assert next_state.frames["target"] is target


def test_with_frame_adds_named_df():
    target = _df()
    state = PipelineState(df=_df())
    next_state = state.with_frame("target", target)
    assert next_state.frames["target"] is target


def test_with_frame_preserves_primary_df():
    df = _df()
    state = PipelineState(df=df)
    next_state = state.with_frame("target", _df())
    assert next_state.df is df


def test_with_df_is_immutable():
    """Original state is unchanged after with_df."""
    df = _df()
    state = PipelineState(df=df)
    state.with_df(_df())
    assert state.df is df


def test_with_frame_is_immutable():
    """Original frames dict is unchanged after with_frame."""
    state = PipelineState(df=_df())
    state.with_frame("target", _df())
    assert "target" not in state.frames


# --- with_updates -----------------------------------------------------------

def test_with_updates_replaces_df():
    new_df = _df()
    state = PipelineState(df=_df())
    next_state = state.with_updates(df=new_df)
    assert next_state.df is new_df


def test_with_updates_keeps_df_when_none():
    df = _df()
    state = PipelineState(df=df)
    next_state = state.with_updates(target=_df())
    assert next_state.df is df


def test_with_updates_adds_frames():
    target = _df()
    state = PipelineState(df=_df())
    next_state = state.with_updates(target=target)
    assert next_state.frames["target"] is target


def test_with_updates_merges_existing_frames():
    existing = _df()
    new_frame = _df()
    state = PipelineState(df=_df(), frames={"existing": existing})
    next_state = state.with_updates(new_frame=new_frame)
    assert next_state.frames["existing"] is existing
    assert next_state.frames["new_frame"] is new_frame


def test_with_updates_overwrites_frame():
    old_frame = _df()
    new_frame = _df()
    state = PipelineState(df=_df(), frames={"target": old_frame})
    next_state = state.with_updates(target=new_frame)
    assert next_state.frames["target"] is new_frame


def test_with_updates_replaces_df_and_adds_frame():
    new_df = _df()
    side_car = _df()
    state = PipelineState(df=_df())
    next_state = state.with_updates(df=new_df, candidates=side_car)
    assert next_state.df is new_df
    assert next_state.frames["candidates"] is side_car


def test_with_updates_is_immutable():
    """Original state unchanged after with_updates."""
    df = _df()
    state = PipelineState(df=df)
    state.with_updates(df=_df(), extra=_df())
    assert state.df is df
    assert "extra" not in state.frames
