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
# MAGIC

# COMMAND ----------

# MAGIC %pip install /Volumes/dbx_dataeng_test_ca_central_01_7405617526458037/raw/libs/fabric_quick_start-0.3.4-py3-none-any.whl --force-reinstall

# COMMAND ----------

# MAGIC %restart_python

# COMMAND ----------

import pkgutil
import fabric_quick_start

for importer, modname, ispkg in pkgutil.walk_packages(
    path=fabric_quick_start.__path__,
    prefix=fabric_quick_start.__name__ + '.',
    onerror=lambda x: None
):
    print(modname)

# COMMAND ----------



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
# from logging.config import dictConfig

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

def create_staging_dataframe(
    data_storage_lakehouse_path: str,
    staging_context: Dict[str, Any],
    global_context: Dict[str, Any],
    current_nb_name: str
) -> DataFrame:
    """
    Creates staging dataframe for TransactionHistory.
    Returns:
        DataFrame: Staging data ready for upsert
    """

    # ============================================================================
    # DATA SOURCE DICTIONARY
    # ============================================================================

    data_sources = {
        "sales_order_header":         "dbx_dataeng_test_ca_central_01_7405617526458037.bronze.SalesOrderHeader",
        "sales_order_detail":         "dbx_dataeng_test_ca_central_01_7405617526458037.bronze.SalesOrderDetail",
        "customer":                   "dbx_dataeng_test_ca_central_01_7405617526458037.bronze.Customer",
        "person":                     "dbx_dataeng_test_ca_central_01_7405617526458037.bronze.Person"
   }

    # ============================================================================
    # 1. GET SOURCE DATA
    # ============================================================================

    query = f'''
        select SalesOrderNumber, OrderDate, TotalDue, FirstName, LastName, c.AccountNumber,
            soh.DueDate, sod.OrderQty, sod.ProductID, sod.UnitPrice, soh.scdDeletedFlag
        from {data_sources["sales_order_header"]} soh
        left join {data_sources["customer"]} c on soh.CustomerID = c.CustomerID
            and c.scdCurrentFlag = 'Y' and c.scdCurrentFlag = 'N' 
        left join {data_sources["sales_order_detail"]} sod on soh.SalesOrderID = sod.SalesOrderID
            and sod.scdCurrentFlag = 'Y' and sod.scdCurrentFlag = 'N'
        left join {data_sources["person"]} p on c.PersonID = p.BusinessEntityID 
            and p.scdCurrentFlag = 'Y' and p.scdCurrentFlag = 'N'
        where 
            soh.scdCurrentFlag = 'Y'
    '''
    source_df = spark.sql(query)

    # ============================================================================
    # 2. TRANSFORM AND ENRICH DATA
    # ============================================================================
    enriched_df = (source_df
        .withColumn("TransactionType", F.lit("PersonTransaction"))
        .withColumn("DueDate", F.col("DueDate").cast("date"))
        .withColumn("OrderDate", F.col("OrderDate").cast("date"))
        .withColumn("TotalDue", F.col("TotalDue").cast("decimal(10,2)"))
        .withColumn("UnitPrice", F.col("UnitPrice").cast("decimal(10,4)"))
        .withColumn("OrderQty", F.col("OrderQty").cast("decimal(19,8)"))
        .withColumn("ProductID", F.col("ProductID").cast("string"))
        
        # .withColumn("FirstName", F.when(F.col("FirstName").isNull(), F.lit("<UNKNOWN>")).otherwise(F.col("FirstName")))
        # .withColumn("LastName", F.when(F.col("LastName").isNull(), F.lit("<UNKNOWN>")).otherwise(F.col("LastName")))
    )

    # ============================================================================
    # 3. ADD LOAD KEY
    # ============================================================================
    source_with_key_df = (
        enriched_df
            .withColumn("scdRowKey", F.concat_ws(
                "~",
                F.col("SalesOrderNumber"),
                F.col("OrderQty").cast("string"),
                F.col("ProductID").cast("string")
            )
        )
    )

    # ============================================================================
    # 4. OUTPUT PROJECTION
    # ============================================================================
    staging_df = (source_with_key_df
        .select(
            "scdRowKey",
            "scdDeletedFlag",
            "SalesOrderNumber",
            "TotalDue",
            "FirstName",
            "LastName",
            "AccountNumber",
            "DueDate",
            "OrderQty",
            "ProductID",
            "UnitPrice",
            "OrderDate"
        )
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