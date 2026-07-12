from __future__ import annotations

from pathlib import Path
import sys

# Ensure local src/ is importable in environments without editable installs.
repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

from spark_quick_start.orchestration.column_policy import ColumnNamingPolicy


def test_default_uses_scd_prefix():
    p = ColumnNamingPolicy.default()
    assert p.row_key_column == "scdRowKey"
    assert p.hash_column == "scdHash"
    assert p.version_column == "scdVersion"
    assert p.effective_from_column == "scdEffectiveFrom"
    assert p.effective_to_column == "scdEffectiveTo"
    assert p.current_flag_column == "scdCurrentFlag"
    assert p.deleted_flag_column == "scdDeletedFlag"
    assert p.source_system_column == "scdSourceSystem"
    assert p.correlation_id_column == "scdCorrelationId"


def test_custom_policy():
    p = ColumnNamingPolicy(
        row_key_column="natKey",
        hash_column="natHash",
        version_column="natVersion",
        effective_from_column="validFrom",
        effective_to_column="validTo",
        current_flag_column="isCurrent",
        deleted_flag_column="isDeleted",
        source_system_column="sourceSystem",
        correlation_id_column="correlationId",
    )
    assert p.row_key_column == "natKey"
    assert p.hash_column == "natHash"


def test_policy_is_frozen():
    import dataclasses
    import pytest
    p = ColumnNamingPolicy.default()
    with pytest.raises(dataclasses.FrozenInstanceError):
        p.row_key_column = "x"  # type: ignore[misc]
