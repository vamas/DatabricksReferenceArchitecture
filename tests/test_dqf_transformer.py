# tests/test_dqf_transformer.py
from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock, patch
import sys

import pytest

# Ensure local src/ is importable in environments without editable installs.
repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

from spark_quick_start.orchestration.transformers.dqf import DQFTransformer
from spark_quick_start.orchestration.transformers.base import LoadContext, SourceTransformer
from spark_quick_start.orchestration.transformers.state import PipelineState
from spark_quick_start.orchestration.models import (
    GlobalContext, StagingContext, SCDContext, RuntimeContext, LoggingContext,
)


def _ctx():
    return LoadContext(
        global_ctx=GlobalContext({"entity_name": "E", "source_system": "S",
                                   "target_table_path": "/t", "staging_table_path": "/s",
                                   "catalog": "test_catalog"}),
        staging_ctx=StagingContext({}),
        scd_ctx=SCDContext({"business_key_column": "id"}),
        runtime_ctx=RuntimeContext({"correlation_id": "abc", "pipeline_name": "p", "application_name": "a"}),
        logging_ctx=LoggingContext({}),
    )


def test_dqf_transformer_is_source_transformer():
    assert issubclass(DQFTransformer, SourceTransformer)


def test_dqf_transformer_calls_build_dataframe():
    mock_df = MagicMock()
    mock_df.columns = ["id", "scdDeletedFlag"]
    mock_result = MagicMock()
    mock_result.dataframe = mock_df

    with patch("spark_quick_start.orchestration.transformers.dqf.build_dataframe",
               return_value=mock_result) as mock_build, \
         patch("spark_quick_start.orchestration.transformers.dqf.convert_legacy_spec",
               return_value={}):
        t = DQFTransformer(dqf_spec={"tables": [{"alias": "t1"}]})
        t._spark = MagicMock()
        state = t.produce(_ctx())

    mock_build.assert_called_once()
    assert isinstance(state, PipelineState)
    assert state.df is mock_df


def test_dqf_transformer_query_id_combines_entity_name_and_correlation_id():
    mock_result = MagicMock()
    mock_result.dataframe = MagicMock()
    mock_result.dataframe.columns = ["id", "scdDeletedFlag"]

    with patch("spark_quick_start.orchestration.transformers.dqf.build_dataframe",
               return_value=mock_result) as mock_build, \
         patch("spark_quick_start.orchestration.transformers.dqf.convert_legacy_spec",
               return_value={}):
        t = DQFTransformer(dqf_spec={"tables": []})
        t._spark = MagicMock()
        t.produce(_ctx())

    call_kwargs = mock_build.call_args
    assert call_kwargs.kwargs.get("query_id") == "E:abc"


def test_dqf_transformer_query_id_falls_back_to_uuid_when_no_correlation():
    mock_result = MagicMock()
    mock_result.dataframe = MagicMock()
    mock_result.dataframe.columns = ["id", "scdDeletedFlag"]
    ctx = LoadContext(
        global_ctx=GlobalContext({"entity_name": "E", "source_system": "S",
                                   "target_table_path": "/t", "staging_table_path": "/s",
                                   "catalog": "test_catalog"}),
        staging_ctx=StagingContext({}),
        scd_ctx=SCDContext({"business_key_column": "id"}),
        runtime_ctx=RuntimeContext({"pipeline_name": "p", "application_name": "a"}),
        logging_ctx=LoggingContext({}),
    )

    with patch("spark_quick_start.orchestration.transformers.dqf.build_dataframe",
               return_value=mock_result) as mock_build, \
         patch("spark_quick_start.orchestration.transformers.dqf.convert_legacy_spec",
               return_value={}):
        t = DQFTransformer(dqf_spec={"tables": []})
        t._spark = MagicMock()
        t.produce(ctx)

    query_id = mock_build.call_args.kwargs.get("query_id")
    assert query_id.startswith("E:")
    assert query_id != "E:"


def test_dqf_transformer_query_id_unique_across_entities_sharing_correlation_id():
    """Two entities in the same parallel batch commonly share one pipeline-level
    correlation_id — query_id must still differ per entity, or fabric_dqf's
    unique-per-query contract (see build_dataframe docstring) is violated."""
    mock_result = MagicMock()
    mock_result.dataframe = MagicMock()
    mock_result.dataframe.columns = ["id", "scdDeletedFlag"]

    def _ctx_for(entity_name: str) -> LoadContext:
        return LoadContext(
            global_ctx=GlobalContext({"entity_name": entity_name, "source_system": "S",
                                       "target_table_path": "/t", "staging_table_path": "/s",
                                       "catalog": "test_catalog"}),
            staging_ctx=StagingContext({}),
            scd_ctx=SCDContext({"business_key_column": "id"}),
            runtime_ctx=RuntimeContext({"correlation_id": "shared-batch-id",
                                         "pipeline_name": "p", "application_name": "a"}),
            logging_ctx=LoggingContext({}),
        )

    query_ids = []
    for entity_name in ("sales_customers", "sales_franchises"):
        with patch("spark_quick_start.orchestration.transformers.dqf.build_dataframe",
                   return_value=mock_result) as mock_build, \
             patch("spark_quick_start.orchestration.transformers.dqf.convert_legacy_spec",
                   return_value={}):
            t = DQFTransformer(dqf_spec={"tables": []})
            t._spark = MagicMock()
            t.produce(_ctx_for(entity_name))
            query_ids.append(mock_build.call_args.kwargs.get("query_id"))

    assert query_ids[0] != query_ids[1]


def _ctx_with_schema(schema_json: dict):
    return LoadContext(
        global_ctx=GlobalContext({
            "entity_name": "E", "source_system": "S",
            "target_table_path": "/t", "staging_table_path": "/s",
            "catalog": "test_catalog",
            "staging_table_schema": schema_json,
        }),
        staging_ctx=StagingContext({}),
        scd_ctx=SCDContext({"business_key_column": "id"}),
        runtime_ctx=RuntimeContext({"correlation_id": "abc", "pipeline_name": "p", "application_name": "a"}),
        logging_ctx=LoggingContext({}),
    )


def test_dqf_schema_enforcement_skipped_when_no_schema():
    """When staging_table_schema is empty, _enforce_schema_on_df is not called."""
    mock_df = MagicMock()
    mock_df.columns = ["id", "scdDeletedFlag"]
    mock_result = MagicMock()
    mock_result.dataframe = mock_df

    with patch("spark_quick_start.orchestration.transformers.dqf.build_dataframe",
               return_value=mock_result), \
         patch("spark_quick_start.orchestration.transformers.dqf.convert_legacy_spec",
               return_value={}):
        t = DQFTransformer(dqf_spec={"tables": []})
        t._spark = MagicMock()
        state = t.produce(_ctx())  # _ctx() has no staging_table_schema

    mock_df.select.assert_not_called()
    assert state.df is mock_df


def test_dqf_schema_enforcement_selects_columns_in_schema_order():
    """When schema set and DQF output matches, columns are selected in schema order."""
    # DQF returns id, scdDeletedFlag, name — but schema order is id, name, scdDeletedFlag
    mock_df = MagicMock()
    mock_df.columns = ["id", "scdDeletedFlag", "name"]
    # df.schema.fields used to build actual StructType — no EXCLUDE_COLUMNS in these
    field_id = MagicMock(); field_id.name = "id"
    field_deleted = MagicMock(); field_deleted.name = "scdDeletedFlag"
    field_name = MagicMock(); field_name.name = "name"
    mock_df.schema = MagicMock()
    mock_df.schema.fields = [field_id, field_deleted, field_name]

    selected_df = MagicMock()
    selected_df.columns = ["id", "name", "scdDeletedFlag"]
    mock_df.select.return_value = selected_df

    mock_result = MagicMock()
    mock_result.dataframe = mock_df

    schema_json = {
        "type": "struct",
        "fields": [
            {"name": "id", "type": "string", "nullable": True, "metadata": {}},
            {"name": "name", "type": "string", "nullable": True, "metadata": {}},
            {"name": "scdDeletedFlag", "type": "boolean", "nullable": True, "metadata": {}},
        ],
    }

    with patch("spark_quick_start.orchestration.transformers.dqf.build_dataframe",
               return_value=mock_result), \
         patch("spark_quick_start.orchestration.transformers.dqf.convert_legacy_spec",
               return_value={}), \
         patch("spark_quick_start.orchestration.transformers.dqf.compare_schemas_primitive_ignore_order",
               return_value=(True, {"missing": [], "extra": [], "type_mismatches": []})) as mock_compare, \
         patch("spark_quick_start.orchestration.transformers.dqf.StructType") as mock_struct_type:

        # expected schema fields (in schema order: id, name, scdDeletedFlag)
        exp_field_id = MagicMock(); exp_field_id.name = "id"
        exp_field_name = MagicMock(); exp_field_name.name = "name"
        exp_field_deleted = MagicMock(); exp_field_deleted.name = "scdDeletedFlag"
        mock_struct_type.fromJson.return_value = MagicMock(
            fields=[exp_field_id, exp_field_name, exp_field_deleted]
        )

        t = DQFTransformer(dqf_spec={"tables": []})
        t._spark = MagicMock()
        state = t.produce(_ctx_with_schema(schema_json))

    mock_compare.assert_called_once()
    mock_df.select.assert_called_once_with("id", "name", "scdDeletedFlag")
    assert state.df is selected_df


def test_dqf_schema_enforcement_raises_on_mismatch():
    """When schema set and DQF output doesn't match, TypeError is raised."""
    mock_df = MagicMock()
    mock_df.columns = ["id", "scdDeletedFlag"]
    field_id = MagicMock(); field_id.name = "id"
    field_deleted = MagicMock(); field_deleted.name = "scdDeletedFlag"
    mock_df.schema = MagicMock()
    mock_df.schema.fields = [field_id, field_deleted]

    mock_result = MagicMock()
    mock_result.dataframe = mock_df

    schema_json = {
        "type": "struct",
        "fields": [
            {"name": "id", "type": "string", "nullable": True, "metadata": {}},
            {"name": "name", "type": "string", "nullable": True, "metadata": {}},  # missing from DQF output
            {"name": "scdDeletedFlag", "type": "boolean", "nullable": True, "metadata": {}},
        ],
    }

    with patch("spark_quick_start.orchestration.transformers.dqf.build_dataframe",
               return_value=mock_result), \
         patch("spark_quick_start.orchestration.transformers.dqf.convert_legacy_spec",
               return_value={}), \
         patch("spark_quick_start.orchestration.transformers.dqf.compare_schemas_primitive_ignore_order",
               return_value=(False, {"missing": ["name"], "extra": [], "type_mismatches": []})), \
         patch("spark_quick_start.orchestration.transformers.dqf.StructType"):

        t = DQFTransformer(dqf_spec={"tables": []})
        t._spark = MagicMock()
        with pytest.raises(TypeError, match="name"):
            t.produce(_ctx_with_schema(schema_json))


def test_dqf_schema_enforcement_excludes_technical_columns_from_comparison():
    """Constants.EXCLUDE_COLUMNS entries in df.schema.fields are stripped before
    comparing against the expected schema and are not included in the select output."""
    from spark_quick_start.orchestration.models import Constants

    mock_df = MagicMock()
    # df has business columns + one EXCLUDE_COLUMNS entry
    excluded_col = Constants.EXCLUDE_COLUMNS[0]  # e.g. "NB_BI_Notebook_Name"
    mock_df.columns = ["id", "scdDeletedFlag", excluded_col]

    # df.schema.fields includes the excluded column
    field_id = MagicMock(); field_id.name = "id"
    field_deleted = MagicMock(); field_deleted.name = "scdDeletedFlag"
    field_excluded = MagicMock(); field_excluded.name = excluded_col
    mock_df.schema = MagicMock()
    mock_df.schema.fields = [field_id, field_deleted, field_excluded]

    selected_df = MagicMock()
    selected_df.columns = ["id", "scdDeletedFlag"]
    mock_df.select.return_value = selected_df

    mock_result = MagicMock()
    mock_result.dataframe = mock_df

    schema_json = {
        "type": "struct",
        "fields": [
            {"name": "id", "type": "string", "nullable": True, "metadata": {}},
            {"name": "scdDeletedFlag", "type": "boolean", "nullable": True, "metadata": {}},
        ],
    }

    with patch("spark_quick_start.orchestration.transformers.dqf.build_dataframe",
               return_value=mock_result), \
         patch("spark_quick_start.orchestration.transformers.dqf.convert_legacy_spec",
               return_value={}), \
         patch("spark_quick_start.orchestration.transformers.dqf.compare_schemas_primitive_ignore_order",
               return_value=(True, {"missing": [], "extra": [], "type_mismatches": []})) as mock_compare, \
         patch("spark_quick_start.orchestration.transformers.dqf.StructType") as mock_struct_type:

        # Set up expected schema fields (no excluded column)
        exp_field_id = MagicMock(); exp_field_id.name = "id"
        exp_field_deleted = MagicMock(); exp_field_deleted.name = "scdDeletedFlag"
        mock_struct_type.fromJson.return_value = MagicMock(
            fields=[exp_field_id, exp_field_deleted]
        )

        t = DQFTransformer(dqf_spec={"tables": []})
        t._spark = MagicMock()
        state = t.produce(_ctx_with_schema(schema_json))

    # StructType was called with fields that EXCLUDE the excluded column
    actual_fields_passed = mock_struct_type.call_args[0][0]
    actual_field_names = [f.name for f in actual_fields_passed]
    assert excluded_col not in actual_field_names
    assert "id" in actual_field_names
    assert "scdDeletedFlag" in actual_field_names

    # select was called WITHOUT the excluded column
    mock_df.select.assert_called_once_with("id", "scdDeletedFlag")
    assert state.df is selected_df


# ---------------------------------------------------------------------------
# implicit_cols tests
# ---------------------------------------------------------------------------

def _ctx_with_schema_and_scd(schema_json: dict, row_key_column: str = "scdRowKey",
                              source_deleted_flag_column: str | None = "scdDeletedFlag"):
    scd_raw: dict = {"business_key_column": row_key_column}
    if source_deleted_flag_column:
        scd_raw["source_deleted_flag_column"] = source_deleted_flag_column
    return LoadContext(
        global_ctx=GlobalContext({
            "entity_name": "E", "source_system": "S",
            "target_table_path": "/t", "staging_table_path": "/s",
            "catalog": "test_catalog",
            "staging_table_schema": schema_json,
        }),
        staging_ctx=StagingContext({}),
        scd_ctx=SCDContext(scd_raw),
        runtime_ctx=RuntimeContext({"correlation_id": "abc", "pipeline_name": "p", "application_name": "a"}),
        logging_ctx=LoggingContext({}),
    )


def test_scd_meta_cols_pass_through_without_schema_declaration():
    """scdRowKey and scdDeletedFlag pass through even when not declared in staging_table_schema."""
    schema_json = {
        "type": "struct",
        "fields": [
            {"name": "id", "type": "string", "nullable": True, "metadata": {}},
            {"name": "name", "type": "string", "nullable": True, "metadata": {}},
        ],
    }

    mock_df = MagicMock()
    mock_df.columns = ["id", "name", "scdRowKey", "scdDeletedFlag"]
    field_id = MagicMock(); field_id.name = "id"
    field_name = MagicMock(); field_name.name = "name"
    field_key = MagicMock(); field_key.name = "scdRowKey"
    field_flag = MagicMock(); field_flag.name = "scdDeletedFlag"
    mock_df.schema = MagicMock()
    mock_df.schema.fields = [field_id, field_name, field_key, field_flag]

    selected_df = MagicMock()
    selected_df.columns = ["id", "name", "scdRowKey", "scdDeletedFlag"]
    mock_df.select.return_value = selected_df
    mock_result = MagicMock()
    mock_result.dataframe = mock_df

    with patch("spark_quick_start.orchestration.transformers.dqf.build_dataframe",
               return_value=mock_result), \
         patch("spark_quick_start.orchestration.transformers.dqf.convert_legacy_spec",
               return_value={}), \
         patch("spark_quick_start.orchestration.transformers.dqf.compare_schemas_primitive_ignore_order",
               return_value=(True, {"missing": [], "extra": ["scdrowkey", "scddeletedflag"], "type_mismatches": []})), \
         patch("spark_quick_start.orchestration.transformers.dqf.StructType") as mock_struct_type:

        exp_id = MagicMock(); exp_id.name = "id"
        exp_name = MagicMock(); exp_name.name = "name"
        mock_struct_type.fromJson.return_value = MagicMock(fields=[exp_id, exp_name])

        t = DQFTransformer(dqf_spec={"tables": []})
        t._spark = MagicMock()
        # must not raise — extras are allowed through
        state = t.produce(_ctx_with_schema_and_scd(schema_json))

    assert state.df is selected_df
    # select is called with declared cols first, extras appended
    mock_df.select.assert_called_once_with("id", "name", "scdRowKey", "scdDeletedFlag")


def test_implicit_cols_appear_after_declared_cols():
    """Implicit columns are appended after declared business columns in output."""
    schema_json = {
        "type": "struct",
        "fields": [
            {"name": "id", "type": "string", "nullable": True, "metadata": {}},
            {"name": "name", "type": "string", "nullable": True, "metadata": {}},
        ],
    }

    mock_df = MagicMock()
    mock_df.columns = ["id", "name", "scdRowKey", "scdDeletedFlag"]
    field_id = MagicMock(); field_id.name = "id"
    field_name = MagicMock(); field_name.name = "name"
    field_key = MagicMock(); field_key.name = "scdRowKey"
    field_flag = MagicMock(); field_flag.name = "scdDeletedFlag"
    mock_df.schema = MagicMock()
    mock_df.schema.fields = [field_id, field_name, field_key, field_flag]

    selected_df = MagicMock()
    selected_df.columns = ["id", "name", "scdRowKey", "scdDeletedFlag"]
    mock_df.select.return_value = selected_df
    mock_result = MagicMock()
    mock_result.dataframe = mock_df

    with patch("spark_quick_start.orchestration.transformers.dqf.build_dataframe",
               return_value=mock_result), \
         patch("spark_quick_start.orchestration.transformers.dqf.convert_legacy_spec",
               return_value={}), \
         patch("spark_quick_start.orchestration.transformers.dqf.compare_schemas_primitive_ignore_order",
               return_value=(True, {"missing": [], "extra": [], "type_mismatches": []})), \
         patch("spark_quick_start.orchestration.transformers.dqf.StructType") as mock_struct_type:

        exp_id = MagicMock(); exp_id.name = "id"
        exp_name = MagicMock(); exp_name.name = "name"
        mock_struct_type.fromJson.return_value = MagicMock(fields=[exp_id, exp_name])

        t = DQFTransformer(dqf_spec={"tables": []})
        t._spark = MagicMock()
        t.produce(_ctx_with_schema_and_scd(schema_json))

    # select should be called with business cols first, then implicit cols
    mock_df.select.assert_called_once_with("id", "name", "scdRowKey", "scdDeletedFlag")


def test_extra_cols_pass_through_silently():
    """Extra columns not in staging_table_schema pass through without error."""
    schema_json = {
        "type": "struct",
        "fields": [
            {"name": "id", "type": "string", "nullable": True, "metadata": {}},
        ],
    }

    mock_df = MagicMock()
    mock_df.columns = ["id", "extra_col", "scdRowKey", "scdDeletedFlag"]
    field_id = MagicMock(); field_id.name = "id"
    field_extra = MagicMock(); field_extra.name = "extra_col"
    field_key = MagicMock(); field_key.name = "scdRowKey"
    field_flag = MagicMock(); field_flag.name = "scdDeletedFlag"
    mock_df.schema = MagicMock()
    mock_df.schema.fields = [field_id, field_extra, field_key, field_flag]

    selected_df = MagicMock()
    selected_df.columns = ["id", "extra_col", "scdRowKey", "scdDeletedFlag"]
    mock_df.select.return_value = selected_df
    mock_result = MagicMock()
    mock_result.dataframe = mock_df

    with patch("spark_quick_start.orchestration.transformers.dqf.build_dataframe",
               return_value=mock_result), \
         patch("spark_quick_start.orchestration.transformers.dqf.convert_legacy_spec",
               return_value={}), \
         patch("spark_quick_start.orchestration.transformers.dqf.compare_schemas_primitive_ignore_order",
               return_value=(True, {"missing": [], "extra": ["extra_col", "scdrowkey", "scddeletedflag"], "type_mismatches": []})), \
         patch("spark_quick_start.orchestration.transformers.dqf.StructType") as mock_struct_type:

        exp_id = MagicMock(); exp_id.name = "id"
        mock_struct_type.fromJson.return_value = MagicMock(fields=[exp_id])

        t = DQFTransformer(dqf_spec={"tables": []})
        t._spark = MagicMock()
        # must not raise — extras are allowed
        state = t.produce(_ctx_with_schema_and_scd(schema_json, source_deleted_flag_column=None))

    assert state.df is selected_df
    mock_df.select.assert_called_once_with("id", "extra_col", "scdRowKey", "scdDeletedFlag")
