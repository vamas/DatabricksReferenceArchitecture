# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "1"
# dependencies = [
#   "pyyaml",
#   "/Workspace/Users/vmasyakin@wayfindercorp.com/WayfinderDatabricksReferenceArchitecture/libs/fabric_quick_start-0.3.6-py3-none-any.whl",
# ]
# ///
# MAGIC %md
# MAGIC ### Custom Global Context Parameters
# MAGIC
# MAGIC Custom parameters in `global_context` are automatically passed to all staging notebooks.
# MAGIC
# MAGIC **Example Access Pattern in Staging Notebooks:**
# MAGIC
# MAGIC ```python
# MAGIC import json
# MAGIC
# MAGIC # Parse load_context parameter passed from parent notebook
# MAGIC context = json.loads(load_context)
# MAGIC
# MAGIC # Access mandatory global parameters
# MAGIC scd_row_key = context["global_context"]["scd_row_key"]
# MAGIC source_system = context["global_context"]["source_system"]
# MAGIC staging_table_path = context["global_context"]["staging_table_path"]
# MAGIC
# MAGIC # Access custom parameters
# MAGIC range_start = context["global_context"]["rangeStartDate"]
# MAGIC range_end = context["global_context"]["rangeEndDate"]
# MAGIC fiscal_year = context["global_context"]["fiscalYear"]
# MAGIC include_inactive = context["global_context"]["includeInactive"]
# MAGIC par_goal_tp = context["global_context"]["PAR_GOAL_TP"]
# MAGIC
# MAGIC # Access timeout configuration (optional, falls back to default)
# MAGIC timeout_seconds = context["global_context"].get("notebook_timeout_seconds", 90)
# MAGIC
# MAGIC # Access resolved lakehouse paths
# MAGIC data_storage_path = context["global_context"]["data_storage_lakehouse_path"]
# MAGIC data_eng_path = context["global_context"]["data_engineering_lakehouse_path"]
# MAGIC
# MAGIC # Access logging configuration
# MAGIC logging_level = context["logging_context"]["logging_level"]
# MAGIC log_file_name = context["logging_context"]["log_file_name"]
# MAGIC
# MAGIC # Use in your staging logic
# MAGIC df_filtered = spark.sql(f"""
# MAGIC     SELECT *
# MAGIC     FROM source_table
# MAGIC     WHERE effective_date >= '{range_start}'
# MAGIC       AND effective_date <= '{range_end}'
# MAGIC       AND fiscal_year = {fiscal_year}
# MAGIC       AND goal_type = '{par_goal_tp}'
# MAGIC """)
# MAGIC ```
# MAGIC
# MAGIC **Benefits:**
# MAGIC - ✓ All custom parameters automatically available in staging notebooks
# MAGIC - ✓ Resolved lakehouse paths available (data_storage_lakehouse_path, data_engineering_lakehouse_path)
# MAGIC - ✓ Logging configuration passed for consistent logging
# MAGIC - ✓ No code changes needed in parent notebook
# MAGIC - ✓ Type-safe access (strings, numbers, booleans, objects, arrays)
# MAGIC - ✓ Consistent across all staging phases
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Stage Load - Unified Load Context
# MAGIC
# MAGIC This notebook loads staging data into destination EDW table using SCD fashion (Type 1 or Type 2).
# MAGIC
# MAGIC ### Key Features
# MAGIC - **Unified Load Context**: Single JSON parameter contains all five context categories
# MAGIC - **Multi-Phase Staging**: Supports multiple staging phases consolidating into single stage table
# MAGIC - **Flexible SCD Configuration**: All SCD parameters optional with sensible defaults
# MAGIC - **Custom Business Parameters**: global_context accepts custom keys for business logic
# MAGIC - **Phase-Specific Parameters**: Each staging phase can have unique configuration
# MAGIC - **Environment Placeholder Resolution**: Automatic substitution of lakehouse paths
# MAGIC
# MAGIC ### Load Process
# MAGIC 1. **Staging Phases** (0 to N): Execute staging notebooks to consolidate records
# MAGIC 2. **Load Phase** (1 only): Load staged data into EDW table using SCD fashion
# MAGIC
# MAGIC ### Input
# MAGIC - **Single Parameter**: `load_context` (JSON string)
# MAGIC - **Five Context Categories**: global, staging, scd, runtime, logging
# MAGIC
# MAGIC ### Output
# MAGIC ```json
# MAGIC {
# MAGIC   "exitValue": {
# MAGIC     "inserted": 0,
# MAGIC     "updated": 0,
# MAGIC     "hwm": "2025-11-25 17:09:28.795322"
# MAGIC   }
# MAGIC }
# MAGIC ```
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Context Architecture
# MAGIC
# MAGIC This notebook implements a **unified load context** with five distinct parameter categories:
# MAGIC
# MAGIC ### 📦 Five Context Categories
# MAGIC
# MAGIC ```
# MAGIC ┌─────────────────────────────────────────────────────────────────────┐
# MAGIC │                      LOAD CONTEXT ARCHITECTURE                       │
# MAGIC ├─────────────────────────────────────────────────────────────────────┤
# MAGIC │                                                                       │
# MAGIC │                      Single JSON Input Parameter                     │
# MAGIC │                      "load_context" (string)                         │
# MAGIC │                              │                                        │
# MAGIC │                              ├─────────────────────────────────┐     │
# MAGIC │                              │                                 │     │
# MAGIC │  ┌───────────────────────────▼──┐    ┌────────────────────────▼───┐ │
# MAGIC │  │ 1. global_context (object)   │    │ 2. staging_context (array) │ │
# MAGIC │  ├──────────────────────────────┤    ├────────────────────────────┤ │
# MAGIC │  │ • scd_row_key ✱              │    │ Array of staging phases:   │ │
# MAGIC │  │ • deleted_flag_column_name ✱ │    │ • nb_name ✱                │ │
# MAGIC │  │ • current_flag_column ✱      │    │ • staging_context (custom) │ │
# MAGIC │  │ • source_system ✱            │    │                            │ │
# MAGIC │  │ • target_table_name ✱        │    │ Drives multi-phase staging │ │
# MAGIC │  │ • staging_table_path ✱       │    │ record consolidation       │ │
# MAGIC │  │ • <custom_keys> (optional)   │    │                            │ │
# MAGIC │  │                              │    │                            │ │
# MAGIC │  │ Business domain parameters   │    │                            │ │
# MAGIC │  └──────────────────────────────┘    └────────────────────────────┘ │
# MAGIC │                                                                       │
# MAGIC │  ┌──────────────────────────────┐    ┌────────────────────────────┐ │
# MAGIC │  │ 3. scd_context (object)      │    │ 4. runtime_context (object)│ │
# MAGIC │  ├──────────────────────────────┤    ├────────────────────────────┤ │
# MAGIC │  │ SCD column/flag overrides:   │    │ • correlation_id ✱         │ │
# MAGIC │  │ • source_system_column       │    │ • pipeline_name ✱          │ │
# MAGIC │  │ • deleted_flag_column        │    │ • application_name ✱       │ │
# MAGIC │  │ • current_flag_column        │    │                            │ │
# MAGIC │  │ • correlation_id_column      │    │ Runtime execution params   │ │
# MAGIC │  │ • effective_from_column      │    │                            │ │
# MAGIC │  │ • effective_to_column        │    └────────────────────────────┘ │
# MAGIC │  │ • version_column             │                                   │
# MAGIC │  │ • hash_column                │    ┌────────────────────────────┐ │
# MAGIC │  │ • default_max_timestamp      │    │ 5. logging_context (object)│ │
# MAGIC │  │ • current_flag_value         │    ├────────────────────────────┤ │
# MAGIC │  │ • inactive_flag_value        │    │ • logging_level ✱          │ │
# MAGIC │  │ • deleted_flag_value         │    │ • log_file_name ✱          │ │
# MAGIC │  │ • not_deleted_flag_value     │    │                            │ │
# MAGIC │  │ • hash_separator             │    │ Logging configuration      │ │
# MAGIC │  │ • load_type                  │    │                            │ │
# MAGIC │  │ • scd_type                   │    └────────────────────────────┘ │
# MAGIC │  │                              │                                   │
# MAGIC │  │ All optional with defaults   │         ✱ = Mandatory            │
# MAGIC │  └──────────────────────────────┘                                   │
# MAGIC │                                                                       │
# MAGIC └─────────────────────────────────────────────────────────────────────┘
# MAGIC ```
# MAGIC
# MAGIC ### 🎯 Design Principles
# MAGIC
# MAGIC 1. **Unified Input**: Single JSON parameter contains all five contexts
# MAGIC 2. **Clear Separation**: Each context has a distinct purpose
# MAGIC 3. **Flexibility**: Custom parameters allowed in global_context and staging_context
# MAGIC 4. **Defaults**: SCD context provides sensible defaults, all optional
# MAGIC 5. **Validation**: Mandatory parameters enforced, clear error messages
# MAGIC
# MAGIC ### 📋 Context Responsibilities
# MAGIC
# MAGIC - **global_context**: Business domain parameters (WHAT to load)
# MAGIC - **staging_context**: Multi-phase staging orchestration (HOW to stage)
# MAGIC - **scd_context**: SCD behavior customization (HOW to track changes)
# MAGIC - **runtime_context**: Pipeline execution metadata (WHO called, WHEN)
# MAGIC - **logging_context**: Log output configuration (WHERE to log)
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Input Parameter
# MAGIC
# MAGIC This notebook accepts a **single JSON string parameter** containing all five context categories:
# MAGIC
# MAGIC **Parameter Name:** `load_context` (string)
# MAGIC
# MAGIC **Structure:**
# MAGIC ```json
# MAGIC {
# MAGIC   "global_context": {
# MAGIC     "scd_row_key": "scdRowKey",
# MAGIC     "deleted_flag_column_name": "scdDeletedFlag",
# MAGIC     "current_flag_column": "scdCurrentFlag",
# MAGIC     "source_system": "PSL",
# MAGIC     "target_table_name": "{DataStorageLakehouse}/Tables/Silver_EDW/GOAL",
# MAGIC     "staging_table_path": "{DataStorageLakehouse}/Tables/Stage_EDW/GOAL",
# MAGIC     "<custom_key>": "custom_value"
# MAGIC   },
# MAGIC   "staging_context": {
# MAGIC     "stages": [
# MAGIC       {
# MAGIC         "nb_name": "NB_BI_Stage_ACAD_LEVEL",
# MAGIC         "staging_context": {
# MAGIC           "source_table": "PS_ACAD_LEVEL",
# MAGIC           "hwm_column": "LAST_UPDATE_DATE"
# MAGIC         }
# MAGIC       }
# MAGIC     ]
# MAGIC   },
# MAGIC   "scd_context": {
# MAGIC     "source_system_column": "scdSourceSystem",
# MAGIC     "deleted_flag_column": "scdDeletedFlag",
# MAGIC     "current_flag_column": "scdCurrentFlag",
# MAGIC     "correlation_id_column": "scdCorrelationId",
# MAGIC     "effective_from_column": "scdEffectiveFrom",
# MAGIC     "effective_to_column": "scdEffectiveTo",
# MAGIC     "version_column": "scdVersion",
# MAGIC     "hash_column": "scdHash",
# MAGIC     "default_max_timestamp": "2999-12-31 23:59:59.999999",
# MAGIC     "current_flag_value": "Y",
# MAGIC     "inactive_flag_value": "N",
# MAGIC     "deleted_flag_value": "Y",
# MAGIC     "not_deleted_flag_value": "N",
# MAGIC     "hash_separator": "~",
# MAGIC     "load_type": "Incremental",
# MAGIC     "scd_type": "scd2"
# MAGIC   },
# MAGIC   "runtime_context": {
# MAGIC     "correlation_id": "pipeline-run-123",
# MAGIC     "pipeline_name": "EDW_GOAL_Load",
# MAGIC     "application_name": "SilverLoad"
# MAGIC   },
# MAGIC   "logging_context": {
# MAGIC     "logging_level": "INFO",
# MAGIC     "log_file_name": "EDW_GOAL_Load"
# MAGIC   }
# MAGIC }
# MAGIC ```
# MAGIC
# MAGIC **Key Principles:**
# MAGIC - ✱ = Mandatory parameter (validation will fail if missing)
# MAGIC - All `scd_context` parameters are optional with defaults
# MAGIC - `global_context` allows custom keys for business logic
# MAGIC - `staging_context.stages[].staging_context` allows custom parameters per phase
# MAGIC - Placeholders `{DataStorageLakehouse}` and `{DataEngineeringLakehouse}` resolved at runtime
# MAGIC
# MAGIC **Output Format:**
# MAGIC ```json
# MAGIC {
# MAGIC   "exitValue": {
# MAGIC     "inserted": 0,
# MAGIC     "updated": 0,
# MAGIC     "hwm": "2025-11-25 17:09:28.795322"
# MAGIC   }
# MAGIC }
# MAGIC ```
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameter Definitions
# MAGIC
# MAGIC Define all input parameters with clear separation of concerns.

# COMMAND ----------

# =============================================================================
# LOAD CONTEXT - Single JSON parameter containing all five context categories
# =============================================================================
# This JSON defines the complete load configuration:
#   - global_context: Business domain parameters (WHAT to load)
#   - staging_context: Multi-phase staging orchestration
#   - scd_context: SCD behavior customization (all optional with defaults)
#   - runtime_context: Pipeline execution metadata
#   - logging_context: Log output configuration
dbutils.widgets.text("load_context", "{}", "Load entity context")
load_context = dbutils.widgets.get("load_context")

print("✓ Load context loaded")
print("  Single JSON parameter contains all five context categories:")
print("    1. global_context   - Business domain parameters")
print("    2. staging_context  - Multi-phase staging orchestration")
print("    3. scd_context      - SCD behavior customization")
print("    4. runtime_context  - Pipeline execution metadata")
print("    5. logging_context  - Log output configuration")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Import Dependencies

# COMMAND ----------

import json
import logging
import uuid
from logging.config import dictConfig

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit

print("✓ Dependencies imported")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Setup Spark Session

# COMMAND ----------

app_name = "App1"
num_partitions = 4

# Create Spark session using application_name from runtime_context
spark = (
    SparkSession.builder
    .appName(app_name)
    .getOrCreate()
)

# spark.conf.set("spark.sql.ansi.enabled", str(ii_flow.Constants.ANSI_ENABLED).lower())
spark.conf.set("spark.sql.shuffle.partitions", num_partitions)

print(f'✓ Spark session created: {app_name}')
# print(f'  - ANSI mode: {ii_flow.Constants.ANSI_ENABLED}')
print(f'  - Shuffle partitions: {num_partitions}')

# COMMAND ----------

# MAGIC %md
# MAGIC ### Execute Load
# MAGIC

# COMMAND ----------

from fabric_quick_start.orchestration import LoadOrchestrator
from fabric_quick_start.orchestration.transformers import DebugTransformer, CandidateGuardTransformer, \
                                    StagingTransformer, ChangeDetectorTransformer, TargetTableTransformer, \
                                    NativeSCDMergeTransformer, DQFTransformer
from fabric_quick_start.adapters import DatabricksAdapter
from fabric_quick_start.orchestration.transformers.base import ProcessTransformer, LoadContext
from fabric_quick_start.orchestration.transformers.state import PipelineState
from pyspark.sql import functions as F


class MarkRowAsDeleted(ProcessTransformer):
    """Mark a single source row as deleted before it reaches ChangeDetectorTransformer."""
    def __init__(self, key_column: str, key_value) -> None:
        self._key_column = key_column
        self._key_value = key_value

    def _run(self, state: PipelineState, ctx: LoadContext) -> PipelineState:
        df = state.df.withColumn(
            ctx.scd_ctx.deleted_flag_column,
            F.when(F.col(self._key_column) == F.lit(self._key_value), F.lit("Y"))
             .otherwise(F.col(ctx.scd_ctx.deleted_flag_column)),
        )
        return state.with_df(df)


class PatchTransformer(ProcessTransformer):
    """Update a single cell in the staged DataFrame before change detection.

    Finds the row matching key_column == key_value and overwrites column_name
    with new_value. All other rows are returned unchanged.

    Args:
        key_column:  Column used to locate the target row (e.g. "scdRowKey", "TransactionID").
        key_value:   Value that identifies the row to patch.
        column_name: Column whose value should be replaced.
        new_value:   Replacement value (must be compatible with the column type).

    Example::

        PatchTransformer(key_column="scdRowKey", key_value="AW2022~1",
                         column_name="Quantity", new_value=999)
    """
    def __init__(self, key_column: str, key_value, column_name: str, new_value) -> None:
        self._key_column = key_column
        self._key_value = key_value
        self._column_name = column_name
        self._new_value = new_value

    def _run(self, state: PipelineState, ctx: LoadContext) -> PipelineState:
        df = state.df.withColumn(
            self._column_name,
            F.when(F.col(self._key_column) == F.lit(self._key_value), F.lit(self._new_value))
             .otherwise(F.col(self._column_name)),
        )
        return state.with_df(df)

has_stages = bool(json.loads(load_context).get("staging_context",{}).get("stages"))
adapter = DatabricksAdapter()
result = (
    LoadOrchestrator(
        load_context_json=load_context,
        spark=spark,
        adapter=adapter,
        data_storage_path="",
        data_eng_path="",
    )
    .set_source(
        has_stages,
        StagingTransformer(),
        DQFTransformer()
    )
    .add(TargetTableTransformer())
    .add(PatchTransformer(key_column="scdRowKey", key_value="bakehouse~2000259",
                          column_name="last_name", new_value='Borzini'))
    .add(ChangeDetectorTransformer())
    .add(CandidateGuardTransformer())
    .add(DebugTransformer("after detection", n=5, frames=["target"]))
    .add(NativeSCDMergeTransformer())
).run()

result

# COMMAND ----------

dbutils.notebook.exit(result.to_json())
