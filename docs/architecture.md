# Architecture

## 1. Overview

This document outlines the solution architecture for a **metadata-driven, environment-agnostic Databricks data engineering platform** that implements a medallion architecture with Unity Catalog integration.

### 1.1 Purpose

The platform is designed to:

- **Orchestrate data pipelines** using metadata-driven configuration rather than hardcoded logic
- **Promote code across environments** (DEV → QA → PROD) without modification
- **Support incremental and full-refresh loads** with SCD Type 1/Type 2 patterns
- **Enable parallel entity execution** with configurable concurrency and error handling
- **Provide structured logging and metrics** for monitoring and observability
- **Maintain source control compatibility** using source-format notebooks and modular Python libraries
- **Deploy via Databricks Asset Bundles** for declarative infrastructure management

### 1.2 Key Design Principles

| Principle | Description |
|-----------|-------------|
| **Metadata-Driven** | Orchestration logic reads from `BI_Control` metadata tables to determine what to load, how to load it, and in what order |
| **Environment Agnostic** | No hardcoded catalog names, schema names, workspace paths, or secrets. All environment-specific values come from configuration |
| **Thin Notebooks** | Notebooks orchestrate and call shared library functions. Business logic lives in `src/` Python modules |
| **Structured Results** | Notebooks return JSON with standardized metrics, error details, and execution status |
| **Idempotent Operations** | Re-running pipelines produces consistent results without duplication |
| **Secure by Default** | Secrets managed via Databricks Secret Scopes / Azure Key Vault. No credentials in code |
| **Testable** | Separation of concerns enables unit and integration testing |

---

## 2. System Architecture

### 2.1 Medallion Architecture

The solution implements a **multi-layer medallion architecture** using Unity Catalog:

```
┌─────────────────────────────────────────────────────────────────────┐
│                       UNITY CATALOG LAYERS                          │
├─────────────────────────────────────────────────────────────────────┤
│                                                                       │
│  Landing / Raw                                                        │
│  ┌──────────────────────────────────────────────────────────────┐  │
│  │ • Source data ingestion (Azure Data Factory, etc.)            │  │
│  │ • Immutable raw files (Parquet, CSV, JSON)                    │  │
│  │ • No transformation                                            │  │
│  └──────────────────────────────────────────────────────────────┘  │
│                              ↓                                        │
│  Bronze                                                               │
│  ┌──────────────────────────────────────────────────────────────┐  │
│  │ • Delta tables with schema validation                         │  │
│  │ • 1:1 mapping to source systems                               │  │
│  │ • Append-only pattern with ingestion metadata                 │  │
│  │ • SCD key columns added (scdRowKey, scdDeletedFlag, etc.)     │  │
│  └──────────────────────────────────────────────────────────────┘  │
│                              ↓                                        │
│  Silver (via Staging)                                                 │
│  ┌──────────────────────────────────────────────────────────────┐  │
│  │ • Business logic transformations                              │  │
│  │ • Multi-phase staging pattern                                 │  │
│  │   - Phase 0-N: Consolidate records into stage table           │  │
│  │   - Load Phase: Merge staged data into Silver target          │  │
│  │ • SCD Type 1/Type 2 change tracking                           │  │
│  │ • Deduplication and data quality enforcement                  │  │
│  └──────────────────────────────────────────────────────────────┘  │
│                              ↓                                        │
│  Gold                                                                 │
│  ┌──────────────────────────────────────────────────────────────┐  │
│  │ • Business-ready aggregates and dimensions                    │  │
│  │ • Optimized for reporting and analytics                       │  │
│  │ • Denormalized fact and dimension tables                      │  │
│  └──────────────────────────────────────────────────────────────┘  │
│                                                                       │
│  BI_Control (Metadata)                                                │
│  ┌──────────────────────────────────────────────────────────────┐  │
│  │ • Entity hierarchy and dependencies                           │  │
│  │ • Parameters and configuration                                │  │
│  │ • Execution state and watermarks                              │  │
│  │ • Column mapping and schema metadata                          │  │
│  └──────────────────────────────────────────────────────────────┘  │
│                                                                       │
└─────────────────────────────────────────────────────────────────────┘
```

### 2.2 High-Level Component Architecture

```
┌──────────────────────────────────────────────────────────────────────┐
│                      DATABRICKS WORKSPACE                             │
├──────────────────────────────────────────────────────────────────────┤
│                                                                        │
│  Source Control (GitHub)                                               │
│  ┌────────────────────────────────────────────────────────────────┐  │
│  │  notebooks/                                                      │  │
│  │    ├── control/         # BI_Control connector                  │  │
│  │    ├── orchestration/   # Application/Group/Entity executors    │  │
│  │    ├── silver/          # Staging notebooks                     │  │
│  │    └── setup/           # Metadata initialization               │  │
│  │                                                                  │  │
│  │  src/data_platform/                                              │  │
│  │    └── runtime_config/  # Environment-agnostic configuration    │  │
│  │                                                                  │  │
│  │  config/                                                         │  │
│  │    ├── dev.yaml         # DEV environment settings              │  │
│  │    ├── qa.yaml          # QA environment settings               │  │
│  │    └── prod.yaml        # PROD environment settings             │  │
│  │                                                                  │  │
│  │  libs/                                                           │  │
│  │    └── fabric_quick_start-*.whl  # External dependencies        │  │
│  └────────────────────────────────────────────────────────────────┘  │
│                              ↓                                         │
│  Databricks Jobs (Orchestration Layer)                                │
│  ┌────────────────────────────────────────────────────────────────┐  │
│  │                                                                  │  │
│  │  Job: Execute Application                                        │  │
│  │    └─→ NB_BI_ExecuteApplication                                 │  │
│  │         ├─→ %run NB_BI_BIControlConnector                       │  │
│  │         │    └─→ Query metadata (get_load_groups)               │  │
│  │         │                                                        │  │
│  │         └─→ For each execution group:                           │  │
│  │              └─→ NB_BI_ExecuteGroupOfEntities                   │  │
│  │                   └─→ Parallel execution (ThreadPoolExecutor)   │  │
│  │                        └─→ NB_BI_LoadEntity (per entity)        │  │
│  │                             ├─→ Phase 0-N: Staging notebooks    │  │
│  │                             │    (NB_BI_Stage_Silver_*)          │  │
│  │                             │                                    │  │
│  │                             └─→ Load Phase: SCD merge           │  │
│  │                                  (fabric_quick_start library)    │  │
│  └────────────────────────────────────────────────────────────────┘  │
│                              ↓                                         │
│  Unity Catalog (Storage Layer)                                        │
│  ┌────────────────────────────────────────────────────────────────┐  │
│  │  {catalog}.control.*         # Metadata tables                  │  │
│  │  {catalog}.bronze.*          # Source system replicas           │  │
│  │  {catalog}.stage.*           # Staging tables                   │  │
│  │  {catalog}.silver.*          # Business entity tables           │  │
│  │  {catalog}.gold.*            # Aggregated reporting tables      │  │
│  └────────────────────────────────────────────────────────────────┘  │
│                                                                        │
└──────────────────────────────────────────────────────────────────────┘
```

---

## 3. Core Components

### 3.1 Notebooks

#### 3.1.1 Control Layer

**[NB_BI_BIControlConnector](../notebooks/control/NB_BI_BIControlConnector.py)**

- **Purpose**: Drop-in replacement for SQL-based `NB_BI_BIControl_Wrapper` using Delta tables
- **Pattern**: `%run` this notebook to get a ready-to-use `connector` object
- **Key Methods**:
  - `get_load_context(entity_name, application_name, correlation_id, job_name)` → Returns JSON load context for one entity
  - `get_load_groups(application_name, correlation_id, job_name)` → Returns all execution groups with per-entity payloads
  - `write_watermark(node_id, watermark_value)` → Persists high-water mark to `state_EntityHierarchyWatermarks`
  
- **Metadata Resolution Logic**:
  - Walks `meta_EntityHierarchy` tree upward from target node
  - Applies parameter inheritance rules (respects `InheritFromParent` flag)
  - Resolves five context categories: `global_context`, `staging_context`, `scd_context`, `runtime_context`, `logging_context`
  - Substitutes environment placeholders (e.g., `{DataStorageLakehouse}`)

#### 3.1.2 Orchestration Layer

**[NB_BI_ExecuteApplication](../notebooks/orchestration/NB_BI_ExecuteApplication.py)**

- **Purpose**: Top-level application orchestrator
- **Inputs**: `application_name`, `correlation_id` (auto-generated if blank)
- **Flow**:
  1. `%run NB_BI_BIControlConnector` to initialize metadata connector
  2. Call `connector.get_load_groups(application_name, correlation_id, job_name)`
  3. For each execution group:
     - Call `NB_BI_ExecuteGroupOfEntities` with entity list
     - Check `fail_group_on_error` flag to determine whether to stop on failure
  4. Return structured JSON result with `has_error` flag
- **Error Handling**: Fail-fast or continue-on-error based on group configuration

**[NB_BI_ExecuteGroupOfEntities](../notebooks/orchestration/NB_BI_ExecuteGroupOfEntities.py)**

- **Purpose**: Parallel execution of entities within an execution group
- **Inputs**: `entity_group` (JSON array), `max_parallel_entities`, `fail_group_on_error`
- **Flow**:
  1. Parse entity_group JSON
  2. Use `ThreadPoolExecutor` to execute entities in parallel (up to `max_parallel_entities`)
  3. Call `NB_BI_LoadEntity` for each entity with its resolved payload
  4. Collect results (status, duration, error details)
  5. Return structured JSON with per-entity metrics
- **Concurrency**: ThreadPoolExecutor with configurable worker pool size
- **Error Handling**: Fail-fast breaks collection; already-started futures may continue

**[NB_BI_LoadEntity](../notebooks/orchestration/NB_BI_LoadEntity.py)**

- **Purpose**: Unified load context handler for single entity (multi-phase staging + SCD load)
- **Input**: `load_context` (single JSON string with five context categories)
- **Load Context Structure**:
  ```json
  {
    "global_context": {
      "scd_row_key": "...",
      "source_system": "...",
      "staging_table_path": "...",
      "target_table_name": "...",
      "<custom_keys>": "..."
    },
    "staging_context": {
      "stages": [
        {
          "nb_name": "NB_BI_Stage_Silver_IOTData",
          "staging_context": { ... }
        }
      ]
    },
    "scd_context": { ... },
    "runtime_context": { ... },
    "logging_context": { ... }
  }
  ```
- **Flow**:
  1. **Phase 0-N (Staging Phases)**: Execute staging notebooks sequentially to consolidate records into stage table
  2. **Load Phase**: Call `fabric_quick_start` library to merge staged data into Silver target using SCD Type 1 or Type 2
  3. Update high-water mark via `connector.write_watermark()`
  4. Return structured JSON with `inserted`, `updated`, `hwm`, `has_error`, `metrics`, `error_details`

#### 3.1.3 Staging Layer

**[NB_BI_Stage_Silver_IOTData](../notebooks/silver/NB_BI_Stage_Silver_IOTData.py)**, **NB_BI_Stage_Silver_SalesOrders**, etc.

- **Purpose**: Business-specific staging logic to prepare data for Silver layer
- **Pattern**: Functional approach with centralized error handling
- **Input**: `stage_context_str` (JSON with `global_context` + `staging_context`)
- **Key Function**: `create_staging_dataframe(data_storage_lakehouse_path, staging_context, global_context, current_nb_name)`
  - Reads from Bronze layer
  - Applies transformations (column renames, type casts, business rules)
  - Adds SCD key columns
  - Returns DataFrame ready for upsert
- **Output**: DataFrame written to stage table; returns structured JSON result
- **Customization Point**: `create_staging_dataframe()` is where business logic goes

#### 3.1.4 Setup Layer

**[1_create_metadata_tables](../notebooks/setup/1_create_metadata_tables.py)**

- **Purpose**: Initialize BI_Control metadata tables (one-time setup per environment)
- **Tables Created**:
  - `meta_EntityHierarchy`: Node hierarchy (Application → LoadEntity → StagingPhase)
  - `meta_Parameters`: Configuration parameters with inheritance
  - `meta_IngestionTableMapping`: Source-to-target table mapping
  - `meta_IngestionColumnMapping`: Column-level mapping and schema
  - `state_EntityHierarchyWatermarks`: High-water marks per entity
  - `state_ExecutionLogs`: (Not shown but implied) Execution history
- **Constraints**: CHECK constraints enforced (NodeType values, ContextSection values, etc.)
- **Safe to Re-run**: All statements use `IF NOT EXISTS`

**[2_setup_applications.ipynb](../notebooks/setup/2_setup_applications.ipynb)**, **99_purge_control_tables.ipynb**

- Helper notebooks for populating metadata and cleanup

### 3.2 Python Libraries

#### 3.2.1 Runtime Configuration

**[src/data_platform/runtime_config/runtime_config.py](../src/data_platform/runtime_config/runtime_config.py)**

- **Purpose**: Environment-agnostic configuration resolution
- **Configuration Sources** (in precedence order):
  1. Databricks widgets
  2. YAML config file (`config/{environment}.yaml`)
  3. Spark configuration
  4. Environment variables
  5. Default values
- **Key Function**: `load_runtime_config(environment: str | None) → RuntimeConfig`
- **Returns**: `RuntimeConfig` dataclass with:
  - `environment`: DEV / QA / PROD
  - `uc_catalog_name`: Unity Catalog name
  - `environment_name`: Human-readable environment label
  - `spark_quick_start_lib_path`: Path to external library in Volumes
  - `spark_quick_start_lib_name`: Library wheel filename
  - `spark_quic_start_lib_catalog`: Catalog containing library volume

#### 3.2.2 External Library

**[libs/fabric_quick_start-0.3.6-py3-none-any.whl](../libs/fabric_quick_start-0.3.6-py3-none-any.whl)**

- **Purpose**: Pre-built SCD orchestration library (external dependency)
- **Key Functions**:
  - `create_staging_main_function()`: Wrapper for staging notebooks
  - SCD Type 1/Type 2 merge logic
  - Watermark handling
  - Data quality framework (DQF)
- **Usage**: Installed via `%pip install` or uploaded to Volumes

### 3.3 Metadata Structure (BI_Control)

The **BI_Control** metadata schema defines the orchestration behavior:

#### 3.3.1 Entity Hierarchy

**`meta_EntityHierarchy`**

```
Application (NodeType='Application')
  └─→ LoadEntity (NodeType='LoadEntity')
       ├─→ StagingPhase (NodeType='StagingPhase', NotebookName='NB_BI_Stage_Silver_*')
       ├─→ StagingPhase (optional)
       └─→ ...
```

| Column | Description |
|--------|-------------|
| `NodeId` | Unique identifier (caller-supplied, not auto-increment) |
| `ParentNodeId` | Foreign key to parent node |
| `NodeType` | `Application`, `LoadEntity`, or `StagingPhase` |
| `NodeName` | Human-readable name |
| `ApplicationName` | Application group name |
| `ExecutionGroup` | Parallel execution group number (determines load order) |
| `NotebookName` | Staging notebook path (for StagingPhase nodes) |
| `TimeoutSeconds` | Notebook timeout |
| `StagingRelativePath` | Stage table path (for LoadEntity) |
| `TargetRelativePath` | Target table path (for LoadEntity) |
| `IngestionTableMappingId` | FK to column mapping metadata |
| `Active` | Whether node is enabled |

#### 3.3.2 Parameters

**`meta_Parameters`**

| Column | Description |
|--------|-------------|
| `NodeId` | FK to `meta_EntityHierarchy` |
| `ContextSection` | `global_context`, `staging_context`, `scd_context`, `runtime_context`, `logging_context` |
| `ParameterKey` | Parameter name |
| `ParameterValue` | Parameter value (string representation) |
| `ParameterType` | `String`, `Integer`, `Boolean`, `DateTime`, `Decimal`, `JSON` |
| `InheritFromParent` | Whether child nodes inherit this parameter |
| `Active` | Whether parameter is enabled |

**Inheritance Rules**:
- Level 0 (the target node itself) always applies
- Ancestor parameters apply only when `InheritFromParent = true`
- On key conflict, the lowest level (closest to target) wins
- Walk stops after 10 levels up

#### 3.3.3 Ingestion Mapping

**`meta_IngestionTableMapping`**: Source system to target table mapping  
**`meta_IngestionColumnMapping`**: Column-level schema and business key definitions

#### 3.3.4 Execution State

**`state_EntityHierarchyWatermarks`**

| Column | Description |
|--------|-------------|
| `NodeId` | FK to `meta_EntityHierarchy` |
| `WatermarkValue` | High-water mark (timestamp or custom value) |
| `LastUpdatedDate` | When watermark was last updated |

**Pattern**: One row per `NodeId`, maintained via MERGE (upsert)

---

## 4. Data Flow

### 4.1 End-to-End Orchestration Flow

```
┌────────────────────────────────────────────────────────────────────┐
│ 1. Databricks Job Triggered                                         │
│    Input: application_name = "SilverLoad"                           │
└────────────────────────────────────────────────────────────────────┘
                              ↓
┌────────────────────────────────────────────────────────────────────┐
│ 2. NB_BI_ExecuteApplication                                         │
│    • %run NB_BI_BIControlConnector                                 │
│    • connector.get_load_groups("SilverLoad", correlation_id, ...)  │
│      → Returns groups with entities and payloads                    │
└────────────────────────────────────────────────────────────────────┘
                              ↓
┌────────────────────────────────────────────────────────────────────┐
│ 3. For Each Execution Group (ExecutionGroup = 1, 2, 3, ...)        │
│    Call: NB_BI_ExecuteGroupOfEntities                              │
│    Input: entity_group = [                                          │
│      {                                                              │
│        "entity_name": "IOTData",                                    │
│        "payload": { /* 5 contexts */ }                              │
│      },                                                             │
│      ...                                                            │
│    ]                                                                │
└────────────────────────────────────────────────────────────────────┘
                              ↓
┌────────────────────────────────────────────────────────────────────┐
│ 4. Parallel Entity Execution (ThreadPoolExecutor)                   │
│    For each entity in group:                                        │
│      Call: NB_BI_LoadEntity                                        │
│      Input: load_context = {                                        │
│        "global_context": { ... },                                   │
│        "staging_context": { "stages": [ ... ] },                    │
│        "scd_context": { ... },                                      │
│        "runtime_context": { ... },                                  │
│        "logging_context": { ... }                                   │
│      }                                                              │
└────────────────────────────────────────────────────────────────────┘
                              ↓
┌────────────────────────────────────────────────────────────────────┐
│ 5. NB_BI_LoadEntity: Multi-Phase Staging                           │
│    Phase 0: Call NB_BI_Stage_Silver_IOTData (staging_context[0])   │
│      • create_staging_dataframe() reads bronze.IOTData              │
│      • Renames columns, casts types, adds SCD keys                  │
│      • Writes to stage.IOTData                                      │
│    Phase 1: (optional) Additional consolidation phases              │
│    ...                                                              │
└────────────────────────────────────────────────────────────────────┘
                              ↓
┌────────────────────────────────────────────────────────────────────┐
│ 6. NB_BI_LoadEntity: Load Phase (SCD Merge)                        │
│    • fabric_quick_start library reads stage.IOTData                │
│    • Compares with silver.IOTData (SCD Type 2)                     │
│    • Merges changes:                                                │
│      - Inserts new records                                          │
│      - Updates changed records (expires old, inserts new version)   │
│      - Marks deleted records                                        │
│    • Returns: { "inserted": 10, "updated": 5, "hwm": "..." }       │
└────────────────────────────────────────────────────────────────────┘
                              ↓
┌────────────────────────────────────────────────────────────────────┐
│ 7. Watermark Update                                                 │
│    connector.write_watermark(node_id, hwm)                         │
│      → MERGE INTO state_EntityHierarchyWatermarks                   │
└────────────────────────────────────────────────────────────────────┘
                              ↓
┌────────────────────────────────────────────────────────────────────┐
│ 8. Result Propagation                                               │
│    NB_BI_LoadEntity → NB_BI_ExecuteGroupOfEntities                 │
│                     → NB_BI_ExecuteApplication                     │
│                     → Databricks Job Result                         │
│                                                                     │
│    Structured JSON with:                                            │
│    • has_error (bool)                                               │
│    • entities_processed (array of per-entity metrics)               │
│    • group_duration_seconds                                         │
│    • error_message, error_trace (if applicable)                     │
└────────────────────────────────────────────────────────────────────┘
```

### 4.2 Load Context Resolution Example

Given a `LoadEntity` node `NodeId=100` with parent hierarchy:

```
Application (NodeId=1, ApplicationName='SilverLoad')
  └─→ LoadEntity (NodeId=100, NodeName='IOTData')
       └─→ StagingPhase (NodeId=101, NotebookName='NB_BI_Stage_Silver_IOTData')
```

And parameters:

| NodeId | ContextSection | ParameterKey | ParameterValue | InheritFromParent |
|--------|----------------|--------------|----------------|-------------------|
| 1      | global_context | source_system | PSL           | true              |
| 1      | runtime_context | max_parallel_staging | 5    | true              |
| 100    | global_context | target_table_name | {DataStorageLakehouse}/Tables/Silver_EDW/IOTData | false |
| 100    | scd_context    | scd_type     | scd2           | false             |

Resolved `load_context` for `NodeId=100`:

```json
{
  "global_context": {
    "source_system": "PSL",
    "target_table_name": "wfc_dev_bronze.silver.IOTData",
    "..."
  },
  "staging_context": {
    "stages": [
      {
        "nb_name": "NB_BI_Stage_Silver_IOTData",
        "staging_context": {}
      }
    ]
  },
  "scd_context": {
    "scd_type": "scd2",
    "..."
  },
  "runtime_context": {
    "max_parallel_staging": 5,
    "correlation_id": "...",
    "..."
  },
  "logging_context": {
    "..."
  }
}
```

**Placeholder Resolution**: `{DataStorageLakehouse}` → `wfc_dev_bronze` (from `runtime_config`)

---

## 5. Configuration and Environment Management

### 5.1 Environment-Specific Configuration

**File**: `config/{environment}.yaml`

Example (`config/dev.yaml`):

```yaml
ENVIRONMENT: dev
ENVIRONMENT_NAME: Development
UC_CATALOG_NAME: wfc_dev_bronze
SPARK_QUICK_START_LIB_PATH: control/libs
SPARK_QUICK_START_LIB_NAME: fabric_quick_start-0.3.6-py3-none-any.whl
SPARK_QUICK_START_LIB_CATALOG: wfc_dev_bronze
```

### 5.2 Configuration Resolution Order

1. **Databricks widgets** (highest precedence)
2. **YAML config file** (`config/{environment}.yaml`)
3. **Spark configuration** (Databricks job parameters)
4. **Environment variables**
5. **Default values** (lowest precedence)

This allows:
- Local testing with YAML overrides
- Job-level overrides via Spark configuration
- Widget-level overrides for ad-hoc runs

### 5.3 Environment Promotion

**No Code Changes Required**:
- Notebooks and libraries are environment-agnostic
- Configuration comes from `config/{environment}.yaml`
- Databricks Bundle `targets` override catalog/schema names
- Secrets managed via environment-specific secret scopes

**Promotion Flow**:
```
DEV (wfc_dev_bronze)   →   QA (wfc_qa_bronze)   →   PROD (wfc_prod_bronze)
   ↓                          ↓                          ↓
Same code                  Same code                  Same code
Different config           Different config           Different config
```

---

## 6. Security Model

### 6.1 Secret Management

- **No secrets in code**: All credentials stored in Databricks Secret Scopes or Azure Key Vault
- **Access via dbutils.secrets.get()**: Notebooks retrieve secrets at runtime
- **Environment-specific scopes**: Each environment has its own secret scope

### 6.2 Unity Catalog Governance

- **Catalog-level isolation**: DEV, QA, PROD use separate catalogs
- **Fine-grained permissions**: GRANT/REVOKE on catalog, schema, table levels
- **Audit logging**: Unity Catalog tracks all data access
- **Data lineage**: Automatic tracking of upstream/downstream dependencies

### 6.3 Service Principals

- **Databricks Jobs run as service principals**: Not user-specific accounts
- **Azure Key Vault integration**: Service principals authenticate to Key Vault-backed secret scopes
- **Principle of least privilege**: Service principals granted only required permissions

---

## 7. Error Handling and Observability

### 7.1 Structured Results

All notebooks return **JSON with standardized schema**:

```json
{
  "has_error": false,
  "metrics": {
    "start_time": "2026-07-09T10:00:00Z",
    "end_time": "2026-07-09T10:05:00Z",
    "duration_seconds": 300,
    "inserted": 100,
    "updated": 50,
    "hwm": "2025-11-25 17:09:28.795322"
  },
  "error_details": {
    "error_message": null,
    "traceback": null
  }
}
```

### 7.2 Error Handling Patterns

| Pattern | Behavior |
|---------|----------|
| **Fail-Fast** | `fail_group_on_error=true`: Stop execution on first entity failure |
| **Continue-on-Error** | `fail_group_on_error=false`: Log error, continue with remaining entities |
| **Centralized Error Handling** | Orchestration notebooks wrap entity execution in try/catch, propagate structured errors |

### 7.3 Logging

- **Correlation IDs**: Track end-to-end execution across notebooks
- **Structured logging**: JSON format for easy parsing
- **Context preservation**: All logs include entity_name, application_name, correlation_id
- **Log levels**: INFO, WARNING, ERROR configurable per execution

### 7.4 Monitoring

- **Databricks Job Metrics**: Duration, success/failure rate, retry count
- **Unity Catalog Audit Logs**: Data access patterns
- **Custom Metrics**: Inserted/updated row counts, watermark progression
- **Alerting**: Job failure notifications via Databricks alerting

---

## 8. Deployment Model

### 8.1 Databricks Asset Bundles

- **Declarative Infrastructure**: YAML definitions for jobs, notebooks, clusters, pipelines
- **Environment Targets**: `dev`, `qa`, `prod` with separate configurations
- **CI/CD Integration**: GitHub Actions or Azure DevOps deploy bundles
- **Idempotent Deployment**: Re-running bundle deployment is safe (no duplication)

### 8.2 Source Control Strategy

- **Source-format notebooks**: `.py` files with `# MAGIC` annotations (not `.dbc` exports)
- **Git branching**: Feature branches → `dev` → `qa` → `main` (prod)
- **Pull requests**: Code review required for merges
- **Automated testing**: Unit tests run in CI pipeline before deployment

### 8.3 Deployment Workflow

```
1. Developer commits to feature branch
2. PR opened → automated tests run
3. PR merged to `dev` branch
4. CI/CD pipeline:
   a. Run unit tests
   b. Deploy bundle to DEV environment
   c. Run integration tests
5. Manual approval → deploy to QA
6. Manual approval → deploy to PROD
```

---

## 9. Testing Strategy

### 9.1 Unit Tests

- **Scope**: Shared library functions in `src/`
- **Framework**: pytest
- **Mocking**: Mock Spark DataFrames, dbutils, BI_Control metadata
- **Coverage Goal**: >80% for shared modules

### 9.2 Integration Tests

- **Scope**: End-to-end entity load flows
- **Environment**: DEV environment with test data
- **Validation**: Check row counts, SCD versioning, watermark updates

### 9.3 Data Quality Validation

- **Schema validation**: Enforce expected columns/types in staging
- **Business rule checks**: Data quality framework (DQF) in `fabric_quick_start` library
- **Completeness checks**: Compare row counts source vs. target

---

## 10. Scalability and Performance

### 10.1 Parallel Execution

- **Entity-level parallelism**: `ThreadPoolExecutor` executes entities concurrently within an execution group
- **Configurable concurrency**: `max_parallel_entities` parameter controls thread pool size
- **Execution groups**: Serialize groups with dependencies (Group 1 → Group 2 → Group 3)

### 10.2 Delta Optimizations

- **Z-ordering**: Optimize tables by business key columns
- **Partitioning**: Partition large tables by date or region
- **Vacuum**: Regularly clean up old file versions

### 10.3 Incremental Loading

- **Watermark-based**: Only load data newer than last watermark
- **SCD change detection**: Only merge changed records (hash-based comparison)
- **Append-only Bronze**: Avoid full table scans on source data

---

## 11. Future Enhancements

### 11.1 Planned Improvements

- **Gold layer implementation**: Business-ready aggregates and star schema
- **Data quality dashboard**: Centralized DQ metrics visualization
- **Metadata-driven schema evolution**: Automatic DDL generation from metadata
- **Advanced retry logic**: Exponential backoff for transient failures
- **Cost optimization**: Auto-scaling clusters, spot instances

### 11.2 Extensibility Points

- **Custom context sections**: Add new context categories beyond the five core contexts
- **Pluggable staging patterns**: Support non-Delta sources (Kafka, REST APIs)
- **Custom SCD types**: Extend beyond SCD Type 1/2 (e.g., hybrid patterns)

---

## 12. References

- [Coding Standards](./coding-standards.md)
- [AGENTS.md](../AGENTS.md)
- [Databricks Asset Bundles Documentation](https://docs.databricks.com/en/dev-tools/bundles/)
- [Unity Catalog Best Practices](https://docs.databricks.com/en/data-governance/unity-catalog/best-practices.html)
- [Delta Lake Documentation](https://docs.delta.io/)