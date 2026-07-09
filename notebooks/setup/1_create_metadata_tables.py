# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "1"
# ///
# MAGIC %md
# MAGIC # Create BI_Control Metadata Tables (Delta)
# MAGIC Run this once to create the six Delta tables that `MetadataConnector` reads from.
# MAGIC Safe to re-run — all statements use `IF NOT EXISTS`.

# COMMAND ----------

# ============================================================================
# CONFIGURE THESE BEFORE RUNNING
# ============================================================================

CATALOG = "wfc_dev_bronze" 
SCHEMA  = "control"            # schema for all six tables

# ============================================================================
# Helpers
# ============================================================================

cat = f"{CATALOG}.{SCHEMA}"

def run_sql(label, sql):
    print(f"  {label}...", end=" ")
    spark.sql(sql)
    print("OK")

def add_constraint(table, name, condition):
    """Add a CHECK constraint; skip silently if it already exists."""
    try:
        spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT {name} CHECK ({condition})")
        print(f"    + constraint {name}")
    except Exception as e:
        if "already exists" in str(e).lower():
            print(f"    ~ constraint {name} (already exists, skipped)")
        else:
            raise

# COMMAND ----------

# ============================================================================
# Schema
# ============================================================================

print(f"\n── Schema: {cat} ──────────────────────────────────────────")
run_sql("create schema", f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

# COMMAND ----------

# ============================================================================
# 1. meta_EntityHierarchy
#    Mirrors [metadata].[EntityHierarchy].
#    NOTE: NodeId has NO IDENTITY — callers supply the key value.
#          Delta cannot enforce UNIQUE or FK constraints; validate in code.
#          CHECK constraints (NodeType values, path rules) ARE enforced.
# ============================================================================

print(f"\n── meta_EntityHierarchy ────────────────────────────────────")
run_sql("create table", f"""
CREATE TABLE IF NOT EXISTS {cat}.meta_EntityHierarchy (
    NodeId                  INT         NOT NULL,
    ParentNodeId            INT,
    NodeType                STRING      NOT NULL,
    NodeName                STRING      NOT NULL,
    ApplicationName         STRING,
    Description             STRING,
    Active                  BOOLEAN     NOT NULL  DEFAULT true,
    ExecutionGroup          INT,
    NotebookName            STRING,
    TimeoutSeconds          INT                   DEFAULT 90,
    StagingSchema           STRING,
    CreatedDate             TIMESTAMP   NOT NULL  DEFAULT current_timestamp(),
    ModifiedDate            TIMESTAMP   NOT NULL  DEFAULT current_timestamp(),
    CreatedBy               STRING      NOT NULL  DEFAULT current_user(),
    ModifiedBy              STRING      NOT NULL  DEFAULT current_user(),
    IngestionTableMappingId INT,
    StagingRelativePath     STRING,
    TargetRelativePath      STRING
)
USING DELTA
TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')
""")

add_constraint(f"{cat}.meta_EntityHierarchy", "chk_NodeType",
    "NodeType IN ('Application', 'LoadEntity', 'StagingPhase')")

add_constraint(f"{cat}.meta_EntityHierarchy", "chk_IngestionMapping_LoadEntityOnly",
    "IngestionTableMappingId IS NULL OR NodeType = 'LoadEntity'")

add_constraint(f"{cat}.meta_EntityHierarchy", "chk_RelativePaths_LoadEntityOnly",
    "NodeType <> 'LoadEntity' OR (StagingRelativePath IS NOT NULL AND TargetRelativePath IS NOT NULL)")

# COMMAND ----------

# ============================================================================
# 2. meta_Parameters
#    Mirrors [metadata].[Parameters].
#    (NodeId, ContextSection, ParameterKey) is logically unique — enforce in code.
# ============================================================================

print(f"\n── meta_Parameters ─────────────────────────────────────────")
run_sql("create table", f"""
CREATE TABLE IF NOT EXISTS {cat}.meta_Parameters (
    ParameterId         INT         NOT NULL,
    NodeId              INT         NOT NULL,
    ContextSection      STRING      NOT NULL,
    ParameterKey        STRING      NOT NULL,
    ParameterValue      STRING      NOT NULL,
    ParameterType       STRING      NOT NULL  DEFAULT 'String',
    Description         STRING,
    IsRequired          BOOLEAN     NOT NULL  DEFAULT false,
    InheritFromParent   BOOLEAN     NOT NULL  DEFAULT true,
    Active              BOOLEAN     NOT NULL  DEFAULT true,
    CreatedDate         TIMESTAMP   NOT NULL  DEFAULT current_timestamp(),
    ModifiedDate        TIMESTAMP   NOT NULL  DEFAULT current_timestamp(),
    CreatedBy           STRING      NOT NULL  DEFAULT current_user(),
    ModifiedBy          STRING      NOT NULL  DEFAULT current_user()
)
USING DELTA
TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')
""")

add_constraint(f"{cat}.meta_Parameters", "chk_ContextSection",
    "ContextSection IN ('global_context','staging_context','scd_context','runtime_context','logging_context')")

add_constraint(f"{cat}.meta_Parameters", "chk_ParameterType",
    "ParameterType IN ('String','Integer','Boolean','DateTime','Decimal','JSON')")

# COMMAND ----------

# ============================================================================
# 3. meta_IngestionTableMapping
#    Mirrors [metadata].[IngestionTableMapping].
#    (TargetSchema, TargetTableName) is logically unique — enforce in code.
# ============================================================================

print(f"\n── meta_IngestionTableMapping ──────────────────────────────")
run_sql("create table", f"""
CREATE TABLE IF NOT EXISTS {cat}.meta_IngestionTableMapping (
    IngestionTableMappingId INT       NOT NULL,
    SourceSystem            STRING    NOT NULL,
    SourceTableSchema       STRING    NOT NULL,
    SourceTableName         STRING    NOT NULL,
    TargetSchema            STRING    NOT NULL,
    TargetTableName         STRING    NOT NULL,
    IsActive                BOOLEAN   NOT NULL  DEFAULT true,
    Description             STRING,
    CreatedDate             TIMESTAMP NOT NULL  DEFAULT current_timestamp(),
    ModifiedDate            TIMESTAMP NOT NULL  DEFAULT current_timestamp(),
    CreatedBy               STRING    NOT NULL  DEFAULT current_user(),
    ModifiedBy              STRING    NOT NULL  DEFAULT current_user()
)
USING DELTA
TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')
""")

# COMMAND ----------

# ============================================================================
# 4. meta_IngestionColumnMapping
#    Mirrors [metadata].[IngestionColumnMapping].
#    (IngestionTableMappingId, SourceColumnName) is logically unique — enforce in code.
#    (IngestionTableMappingId, ColumnOrder)      is logically unique — enforce in code.
# ============================================================================

print(f"\n── meta_IngestionColumnMapping ─────────────────────────────")
run_sql("create table", f"""
CREATE TABLE IF NOT EXISTS {cat}.meta_IngestionColumnMapping (
    IngestionColumnMappingId INT       NOT NULL,
    IngestionTableMappingId  INT       NOT NULL,
    SourceColumnName         STRING    NOT NULL,
    TargetColumnName         STRING    NOT NULL,
    SourceDataType           STRING,
    DataFactoryType          STRING,
    SparkType                STRING,
    IsNullable               BOOLEAN   NOT NULL  DEFAULT true,
    IsBusinessKey            BOOLEAN   NOT NULL  DEFAULT false,
    IsDeleteIndicator        BOOLEAN   NOT NULL  DEFAULT false,
    ColumnOrder              INT       NOT NULL,
    IsChangeDetection        BOOLEAN   NOT NULL  DEFAULT false,
    IsActive                 BOOLEAN   NOT NULL  DEFAULT true,
    Description              STRING,
    CreatedDate              TIMESTAMP NOT NULL  DEFAULT current_timestamp(),
    ModifiedDate             TIMESTAMP NOT NULL  DEFAULT current_timestamp(),
    CreatedBy                STRING    NOT NULL  DEFAULT current_user(),
    ModifiedBy               STRING    NOT NULL  DEFAULT current_user()
)
USING DELTA
TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')
""")

# COMMAND ----------

# ============================================================================
# 5. state_EntityHierarchyWatermarks
#    Mirrors [state].[EntityHierarchyWatermarks].
#    Design: one row per NodeId, maintained via MERGE (upsert).
#    The connector reads this as a simple NodeId → WatermarkValue dict,
#    so one-row-per-NodeId semantics must be preserved at write time.
#    No identity column (§7 gotcha #1 — identity blocks concurrent writes).
# ============================================================================

print(f"\n── state_EntityHierarchyWatermarks ─────────────────────────")
run_sql("create table", f"""
CREATE TABLE IF NOT EXISTS {cat}.state_EntityHierarchyWatermarks (
    NodeId          INT         NOT NULL,
    WatermarkValue  STRING      NOT NULL  DEFAULT '1900-01-01 00:00:00.000000',
    CreatedDate     TIMESTAMP   NOT NULL  DEFAULT current_timestamp(),
    ModifiedDate    TIMESTAMP   NOT NULL  DEFAULT current_timestamp(),
    CreatedBy       STRING      NOT NULL  DEFAULT current_user(),
    ModifiedBy      STRING      NOT NULL  DEFAULT current_user()
)
USING DELTA
TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')
""")

# COMMAND ----------

# ============================================================================
# 6. env_Config
#    Mirrors [env].[Config].
#    Stores environment-level config (e.g. UNITY_CATALOG_NAME).
#    ConfigKey is logically unique — enforce in code.
# ============================================================================

print(f"\n── env_Config ──────────────────────────────────────────────")
run_sql("create table", f"""
CREATE TABLE IF NOT EXISTS {cat}.env_Config (
    ConfigId        INT         NOT NULL,
    ConfigKey       STRING      NOT NULL,
    ConfigValue     STRING      NOT NULL,
    ValueType       STRING      NOT NULL  DEFAULT 'String',
    CreatedDate     TIMESTAMP   NOT NULL  DEFAULT current_timestamp(),
    ModifiedDate    TIMESTAMP   NOT NULL  DEFAULT current_timestamp(),
    CreatedBy       STRING      NOT NULL  DEFAULT current_user(),
    ModifiedBy      STRING      NOT NULL  DEFAULT current_user()
)
USING DELTA
TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')
""")

add_constraint(f"{cat}.env_Config", "chk_Config_ValueType",
    "ValueType IN ('String','Integer','Boolean','DateTime','Decimal','JSON')")

# COMMAND ----------

# ============================================================================
# Verify — show all six tables
# ============================================================================

print(f"\n── Verification ────────────────────────────────────────────")
tables_df = spark.sql(f"SHOW TABLES IN {cat}")
tables_df.show(truncate=False)
print("Done. All tables created successfully.")
