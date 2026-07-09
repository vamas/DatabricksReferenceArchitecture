# Databricks notebook source
# MAGIC %md
# MAGIC ## Staging Data Notebook Template v2.0 (Functional Approach)
# MAGIC
# MAGIC This template uses a functional programming approach for producing staging data. The notebook is designed to be executed from a main staging notebook with comprehensive error handling and result reporting.
# MAGIC
# MAGIC **Key Features:**
# MAGIC - Pure functional design with strict separation of concerns
# MAGIC - Business logic isolated from error handling
# MAGIC - Centralized error handling with context preservation
# MAGIC - Structured result object for parent notebook integration
# MAGIC - Comprehensive logging with correlation tracking
# MAGIC - Idempotent operations with rollback capability
# MAGIC
# MAGIC **v2.0 Changes:**
# MAGIC - `create_staging_dataframe()` is now a pure transformation function
# MAGIC - All validation and error handling moved to orchestration layer
# MAGIC - Cleaner separation between business logic and infrastructure concerns
# MAGIC
# MAGIC #### Input
# MAGIC - `stage_context_str` (str): Execution context JSON string containing all global and local parameters that drive the domain logic.
# MAGIC
# MAGIC #### Output
# MAGIC JSON dict with:
# MAGIC - `status` (str): "success", "error", or "warning"
# MAGIC - `has_error` (bool): Indicates whether a critical error occurred
# MAGIC - `error_details` (dict): Error type, message, and traceback if applicable
# MAGIC - `metrics` (dict): Execution metrics (source_count, target_count, duration, etc.)
# MAGIC - `logs` (str): Captured log output with correlation tracking

# COMMAND ----------

from fabric_quick_start.fabric_load_orchestration import create_staging_main_function
from fabric_quick_start.adapters import FabricAdapter

# COMMAND ----------

from os.path import abspath
import random
import uuid
import json
import sys
import traceback
import time
from datetime import datetime
from typing import Dict, Any, Optional, Tuple, List
from dataclasses import dataclass, asdict

import logging

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC #### Input parameters

# COMMAND ----------

dbutils.widgets.text("stage_context_str", "{}", "Staging phase context JSON")
stage_context_str = dbutils.widgets.get("stage_context_str")
print(stage_context_str)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Business Logic - Staging DataFrame Creation
# MAGIC
# MAGIC **This is the primary function to customize for your specific staging needs.**
# MAGIC
# MAGIC This function is a pure transformation function focused solely on dataframe creation.
# MAGIC All error handling, validation, and logging are managed by the calling function.

# COMMAND ----------

# Column rename map: Bronze source name -> Silver target name
COLUMN_RENAMES = {
    "MI_dir_L0_1_weight":   "MI_Dir_Weight",
    "MI_dir_L0_1_mean":     "MI_Dir_Mean",
    "MI_dir_L0_1_variance": "MI_Dir_Variance",
    "H_L0_1_weight":        "H_Weight",
    "H_L0_1_mean":          "H_Mean",
    "H_L0_1_variance":      "H_Variance",
    "HH_L0_1_weight":       "HH_Weight",
    "HH_L0_1_mean":         "HH_Mean",
    "HH_L0_1_std":          "HH_Std",
    "HH_L0_1_magnitude":    "HH_Magnitude",
    "HH_L0_1_radius":       "HH_Radius",
    "HH_L0_1_covariance":   "HH_Covariance",
    "HH_L0_1_pcc":          "HH_Pcc",
    "HH_jit_L0_1_weight":   "HH_Jit_Weight",
    "HH_jit_L0_1_mean":     "HH_Jit_Mean",
    "HH_jit_L0_1_variance": "HH_Jit_Variance",
    "HpHp_L0_1_weight":     "HpHp_Weight",
    "HpHp_L0_1_mean":       "HpHp_Mean",
    "HpHp_L0_1_std":        "HpHp_Std",
    "HpHp_L0_1_magnitude":  "HpHp_Magnitude",
    "HpHp_L0_1_radius":     "HpHp_Radius",
    "HpHp_L0_1_covariance": "HpHp_Covariance",
    "HpHp_L0_1_pcc":        "HpHp_Pcc",
    "Device_Name":          "DeviceName",
    "Attack":               "Attack",
    "Attack_subType":       "AttackSubType",
    "label":                "Label",
}

# COMMAND ----------

def create_staging_dataframe(
    data_storage_lakehouse_path: str,
    staging_context: Dict[str, Any],
    global_context: Dict[str, Any],
    current_nb_name: str
) -> DataFrame:
    """
    Creates staging dataframe for Silver IOTData.
    Reads from bronze.IOTData, renames columns to Silver conventions,
    and adds SCD key columns.

    Returns:
        DataFrame: Staging data ready for upsert
    """

    # ============================================================================
    # DATA SOURCE DICTIONARY
    # ============================================================================

    data_sources = {
        "iot_data": "dbx_dataeng_test_ca_central_01_7405617526458037.bronze.IOTData",
    }

    # ============================================================================
    # 1. GET SOURCE DATA
    # ============================================================================

    source_df = spark.read.table(data_sources["iot_data"])

    # ============================================================================
    # 2. RENAME COLUMNS AND CAST TYPES (Bronze -> Silver naming convention)
    # Bronze stores all numeric feature columns as strings (stored procedure
    # limitation: 'double' SparkType is not recognised, defaults to string).
    # Cast them back to double here so Silver has properly typed data.
    # ============================================================================

    _double_columns = {
        "MI_dir_L0_1_weight", "MI_dir_L0_1_mean", "MI_dir_L0_1_variance",
        "H_L0_1_weight", "H_L0_1_mean", "H_L0_1_variance",
        "HH_L0_1_weight", "HH_L0_1_mean", "HH_L0_1_std", "HH_L0_1_magnitude",
        "HH_L0_1_radius", "HH_L0_1_covariance", "HH_L0_1_pcc",
        "HH_jit_L0_1_weight", "HH_jit_L0_1_mean", "HH_jit_L0_1_variance",
        "HpHp_L0_1_weight", "HpHp_L0_1_mean", "HpHp_L0_1_std", "HpHp_L0_1_magnitude",
        "HpHp_L0_1_radius", "HpHp_L0_1_covariance", "HpHp_L0_1_pcc",
    }

    renamed_df = source_df
    for bronze_name, silver_name in COLUMN_RENAMES.items():
        renamed_df = renamed_df.withColumnRenamed(bronze_name, silver_name)
        if bronze_name in _double_columns:
            renamed_df = renamed_df.withColumn(silver_name, F.col(silver_name).cast("double"))

    # ============================================================================
    # 3. ADD LOAD KEY
    # ============================================================================

    # Reuse the row_hash already stored in bronze.IOTData (computed and deduped
    # at raw ingest time) rather than recomputing SHA-256 across 27 columns here.
    # Bronze guarantees uniqueness — no need to rehash in Silver.
    staging_df = (
        renamed_df
        .withColumn("scdRowKey", F.col("row_hash"))
        .withColumn("scdDeletedFlag", F.lit("N"))
    )

    # ============================================================================
    # 4. OUTPUT PROJECTION
    # ============================================================================

    staging_df = staging_df.select(
        "scdRowKey",
        "scdDeletedFlag",
        "MI_Dir_Weight",
        "MI_Dir_Mean",
        "MI_Dir_Variance",
        "H_Weight",
        "H_Mean",
        "H_Variance",
        "HH_Weight",
        "HH_Mean",
        "HH_Std",
        "HH_Magnitude",
        "HH_Radius",
        "HH_Covariance",
        "HH_Pcc",
        "HH_Jit_Weight",
        "HH_Jit_Mean",
        "HH_Jit_Variance",
        "HpHp_Weight",
        "HpHp_Mean",
        "HpHp_Std",
        "HpHp_Magnitude",
        "HpHp_Radius",
        "HpHp_Covariance",
        "HpHp_Pcc",
        "DeviceName",
        "Attack",
        "AttackSubType",
        "Label",
    )

    return staging_df

# COMMAND ----------

# MAGIC %md
# MAGIC #### Execute and Return Results
# MAGIC
# MAGIC Execute the main function and return results to the parent notebook.

# COMMAND ----------

# Create main function using factory
main = create_staging_main_function(create_staging_dataframe)

# Execute
result = main(stage_context_str)
dbutils.notebook.exit(result.to_json())
