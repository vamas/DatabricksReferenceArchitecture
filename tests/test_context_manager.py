"""
tests/test_context_manager.py — Unit tests for orchestration/context_manager.py.

No Spark required. All tests are pure Python.
"""
from __future__ import annotations

from pathlib import Path
import sys
import json

import pytest

# Ensure local src/ is importable in environments without editable installs.
repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

from spark_quick_start.orchestration.context_manager import LoadContextManager, parse_context


# ============================================================================
# FIXTURE — minimal valid context JSON
# ============================================================================

MINIMAL_CTX = {
    "global_context": {
        "catalog": "test_catalog",
        "entity_name": "Person",
        "source_system": "SRC",
        "target_table_path": "/tmp/target",
        "staging_table_path": "/tmp/stage",
    },
    "staging_context": {"stages": [{"nb_name": "NB_Stage_Person"}]},
    "scd_context": {"business_key_column": "id"},
    "runtime_context": {
        "correlation_id": "corr-abc",
        "pipeline_name": "PL_Person",
        "application_name": "EDW",
    },
    "logging_context": {
        "logging_level": "INFO",
        "log_file_name": "test_log",
        "log_file_dir": "/tmp/logs",
    },
}


def _minimal_json(**overrides) -> str:
    """Return a copy of MINIMAL_CTX serialised to JSON, with optional top-level overrides."""
    ctx = {**MINIMAL_CTX, **overrides}
    return json.dumps(ctx)


def _parsed_manager(**overrides) -> LoadContextManager:
    return LoadContextManager(_minimal_json(**overrides)).parse("", "")


# ============================================================================
# LoadContextManager — parse()
# ============================================================================


class TestLoadContextManagerParse:
    def test_parse_resolves_storage_placeholder(self):
        raw = json.dumps({
            **MINIMAL_CTX,
            "global_context": {
                **MINIMAL_CTX["global_context"],
                "staging_table_path": "{DataStorageLakehouse}/staging/person",
            },
        })
        mgr = LoadContextManager(raw).parse("/resolved_storage", "")
        assert "/resolved_storage" in mgr.global_ctx.staging_table_path

    def test_parse_resolves_eng_placeholder(self):
        raw = json.dumps({
            **MINIMAL_CTX,
            "global_context": {
                **MINIMAL_CTX["global_context"],
                "target_table_path": "{DataEngineeringLakehouse}/Tables/person",
            },
        })
        mgr = LoadContextManager(raw).parse("", "/resolved_eng")
        assert "/resolved_eng" in mgr.global_ctx.target_table_path

    def test_parse_injects_custom_params(self):
        mgr = LoadContextManager(_minimal_json()).parse("/data_storage", "/data_eng")
        assert mgr.global_ctx.custom_params["data_storage_lakehouse_path"] == "/data_storage"

    def test_parse_invalid_json_raises(self):
        mgr = LoadContextManager("not valid json at all }{")
        with pytest.raises((ValueError, Exception)):
            mgr.parse("", "")

    def test_parse_sets_all_five_contexts(self):
        mgr = LoadContextManager(_minimal_json()).parse("", "")
        assert mgr.global_ctx is not None
        assert mgr.staging_ctx is not None
        assert mgr.scd_ctx is not None
        assert mgr.runtime_ctx is not None
        assert mgr.logging_ctx is not None


# ============================================================================
# LoadContextManager — validate_all()
# ============================================================================


class TestLoadContextManagerValidate:
    def test_validate_all_passes_on_valid_json(self):
        mgr = LoadContextManager(_minimal_json()).parse("", "")
        mgr.validate_all()  # must not raise

    def test_validate_before_parse_raises(self):
        mgr = LoadContextManager(_minimal_json())
        with pytest.raises(ValueError, match="parsed before validation"):
            mgr.validate_all()

    def test_validate_missing_entity_name_raises(self):
        raw = json.dumps({
            **MINIMAL_CTX,
            "global_context": {
                **MINIMAL_CTX["global_context"],
                "entity_name": "",
            },
        })
        mgr = LoadContextManager(raw).parse("", "")
        with pytest.raises(ValueError, match="entity_name"):
            mgr.validate_all()

    def test_dqf_context_non_dict_raises(self):
        raw = json.dumps({**MINIMAL_CTX, "dqf_context": ["rule1", "rule2"]})
        with pytest.raises(ValueError, match="dqf_context must be a JSON object"):
            LoadContextManager(raw).parse("", "")


# ============================================================================
# LoadContextManager — build_staging_phase_context()
# ============================================================================


class TestLoadContextManagerBuildStagingPhaseContext:
    def test_returns_four_required_keys(self):
        mgr = _parsed_manager()
        phase = mgr.build_staging_phase_context(0, "NB_Stage_Person")
        assert "global_context" in phase
        assert "staging_context" in phase
        assert "runtime_context" in phase
        assert "logging_context" in phase

    def test_staging_table_path_includes_nb_name(self):
        mgr = _parsed_manager()
        phase = mgr.build_staging_phase_context(0, "NB_Stage_Person")
        assert phase["global_context"]["staging_table_path"].endswith("__NB_Stage_Person")

    def test_staging_table_path_unaffected_by_path_field(self):
        # path is the notebook execution location, not a table path modifier
        mgr = LoadContextManager(_minimal_json(
            staging_context={"stages": [{"nb_name": "NB_Stage_Person", "path": "/Workspace/Repos/project/NB_Stage_Person"}]}
        )).parse("", "")
        phase = mgr.build_staging_phase_context(0, "NB_Stage_Person")
        assert phase["global_context"]["staging_table_path"].endswith("__NB_Stage_Person")

    def test_invalid_stage_index_raises(self):
        mgr = _parsed_manager()
        with pytest.raises(ValueError, match="Invalid stage index"):
            mgr.build_staging_phase_context(99, "NB_Stage_Person")

    def test_before_parse_raises(self):
        mgr = LoadContextManager(_minimal_json())
        with pytest.raises(ValueError, match="parsed before"):
            mgr.build_staging_phase_context(0, "NB_Stage_Person")


# ============================================================================
# parse_context()
# ============================================================================


class TestParseContext:
    def _stage_ctx_str(self, include_correlation_id: bool = True) -> str:
        runtime: dict = {"pipeline_name": "PL_Person", "application_name": "EDW"}
        if include_correlation_id:
            runtime["correlation_id"] = "corr-abc"
        return json.dumps({
            "global_context": {"source_system": "SRC", "staging_table_path": "/tmp/stage"},
            "staging_context": {"filter_date": "2024-01-01"},
            "logging_context": {"logging_level": "INFO", "log_file_name": "test_log"},
            "runtime_context": runtime,
        })

    def test_returns_six_tuple(self):
        result = parse_context(self._stage_ctx_str(), adapter=None)
        assert len(result) == 6

    def test_global_context_source_system(self):
        gc, *_ = parse_context(self._stage_ctx_str(), adapter=None)
        assert gc["source_system"] == "SRC"

    def test_generates_correlation_id_if_missing(self):
        ctx_str = self._stage_ctx_str(include_correlation_id=False)
        _, _, _, _, cid, _ = parse_context(ctx_str, adapter=None)
        assert cid  # non-empty string
        assert isinstance(cid, str)

    def test_missing_required_key_raises(self):
        # logging_context is absent
        ctx_str = json.dumps({
            "global_context": {"source_system": "SRC"},
            "staging_context": {},
            "runtime_context": {"correlation_id": "c"},
        })
        with pytest.raises(ValueError, match="Missing required context keys"):
            parse_context(ctx_str, adapter=None)
