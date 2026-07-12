from __future__ import annotations

from pathlib import Path
import sys

import pytest

# Ensure local src/ is importable in environments without editable installs.
repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

from spark_quick_start.orchestration.models import SCDContext


def test_source_system_from_source_defaults_to_false():
    ctx = SCDContext({"business_key_column": "id"})
    assert ctx.source_system_from_source is False


def test_source_system_from_source_can_be_set_true():
    ctx = SCDContext({"business_key_column": "id", "source_system_from_source": True})
    assert ctx.source_system_from_source is True


def test_source_system_from_source_false_explicit():
    ctx = SCDContext({"business_key_column": "id", "source_system_from_source": False})
    assert ctx.source_system_from_source is False
