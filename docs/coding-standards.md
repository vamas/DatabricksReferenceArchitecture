# Coding Standards

## 1. Purpose

This document defines coding standards for the Databricks data engineering project.

The goal is to keep the solution:

* source-control friendly
* environment agnostic
* metadata driven
* secure
* testable
* maintainable
* compatible with Databricks Asset Bundles / Declarative Automation Bundles
* suitable for DEV, QA, and PROD promotion

These standards apply to:

* Databricks notebooks
* Python shared libraries
* Databricks Bundle resources
* orchestration logic
* BI_Control integration
* tests
* documentation

---

# 2. Core Principles

## 2.1 Keep Notebooks Thin

Databricks notebooks should not contain large amounts of reusable business logic.

Notebook responsibilities should be limited to:

1. Reading input parameters.
2. Initializing environment/bootstrap logic.
3. Resolving runtime context.
4. Calling shared Python library functions.
5. Logging execution status and metrics.
6. Returning a structured result.

Reusable logic must be placed under `src/`.

Avoid copying the same helper functions into multiple notebooks.

---

## 2.2 Use Shared Libraries for Reusable Logic

Shared logic belongs in Python modules under `src/`.

Examples of shared logic:

* configuration resolution
* BI_Control access
* load context parsing
* orchestration helpers
* Delta merge logic
* schema validation
* SCD handling
* logging helpers
* data quality checks
* Spark utility functions

Notebook-specific code should be minimal.

---

## 2.3 Keep Code Environment Agnostic

Do not hardcode environment-specific values.

Avoid hardcoding:

* catalog names
* schema names
* workspace names
* workspace URLs
* storage paths
* secret scope names
* secret keys
* service principal IDs
* job IDs
* cluster IDs
* branch names
* user-specific paths

Environment-specific values must come from one of the following:

* Databricks Bundle variables
* Databricks job parameters
* notebook widgets
* BI_Control metadata
* Databricks secrets
* Key Vault-backed secret scopes
* approved configuration files

---

## 2.4 Prefer Metadata-Driven Behavior

The solution uses BI_Control as the metadata and control layer.

Do not hardcode entity-specific orchestration decisions in notebooks or jobs when they should come from metadata.

Metadata should drive:

* active/inactive entities
* application grouping
* entity execution order
* parallelism settings
* source objects
* target objects
* load type
* watermark handling
* staging configuration
* entity schema metadata
* merge behavior where applicable

---

## 2.5 Source Control Everything Possible

The following should be source-controlled where practical:

* notebooks
* Python libraries
* Databricks Bundle configuration
* job definitions
* permissions definitions
* deployment variables
* documentation
* tests
* SQL scripts
* metadata seed scripts

Avoid clickops for anything that can be reliably managed through source control and deployment automation.

---

# 3. Repository Standards

## 3.1 Recommended Repository Structure

```text
repo-root/
│
├── AGENTS.md
├── databricks.yml
├── README.md
│
├── .github/
│   ├── copilot-instructions.md
│   ├── instructions/
│   ├── prompts/
│   └── workflows/
│
├── resources/
│   ├── jobs/
│   ├── variables/
│   └── permissions/
│
├── notebooks/
│   ├── orchestration/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   ├── common/
│   └── _bootstrap/
│
├── src/
│   └── fabric_quick_start/
│
├── tests/
│
├── sql/
│   ├── bi_control/
│   ├── ddl/
│   └── seed/
│
└── docs/
    ├── architecture.md
    ├── orchestration.md
    ├── deployment.md
    ├── coding-standards.md
    └── runbook.md
```

---

## 3.2 Naming Conventions

Use consistent, descriptive names.

### Notebooks

Use notebook names that describe purpose and layer.

Examples:

```text
NB_BI_ExecuteApplication
NB_BI_ExecuteGroupOfEntities
NB_BI_LoadEntity
NB_Bronze_LoadEntity
NB_Silver_Stage_Customer
NB_Silver_Stage_SalesOrder
```

### Jobs

Use stable job names.

Examples:

```text
JB_NB_Master
JB_Bronze_Load
JB_Silver_Load
JB_Gold_Load
```

### Python Modules

Use lowercase module names with underscores.

Examples:

```text
orchestration.py
load_context.py
metadata_client.py
delta_merge.py
scd2.py
validation.py
config.py
logging_utils.py
```

### Functions

Use `snake_case`.

Examples:

```python
resolve_environment_config()
build_load_context()
execute_entity()
merge_scd2()
validate_schema()
```

### Classes

Use `PascalCase`.

Examples:

```python
LoadContext
EntityConfig
ExecutionResult
MetadataClient
```

### Constants

Use uppercase names.

Examples:

```python
DEFAULT_PARALLELISM
MAX_WIDGET_VALUE_LENGTH
CURRENT_FLAG_COLUMN
```

---

# 4. Databricks Notebook Standards

## 4.1 Notebook Format

Use source-format notebooks compatible with Git.

Avoid relying on notebook UI state.

Do not depend on manually selected clusters, temporary UI settings, or unsaved environment panel changes.

---

## 4.2 Notebook Structure

Every executable notebook should follow this structure:

```python
# Databricks notebook source

# COMMAND ----------
# 1. Bootstrap

# COMMAND ----------
# 2. Imports

# COMMAND ----------
# 3. Input parameters

# COMMAND ----------
# 4. Configuration resolution

# COMMAND ----------
# 5. Validation

# COMMAND ----------
# 6. Execution

# COMMAND ----------
# 7. Result handling
```

---

## 4.3 Notebook Bootstrap

Notebook bootstrap should be standardized.

Do not duplicate custom repo-root detection logic across many folders.

Prefer one of the following:

1. A shared `_bootstrap` notebook.
2. A shared Python bootstrap module.
3. Databricks job configuration that installs or exposes the project package.
4. Databricks Bundle configuration that ensures the package is available.

Example pattern:

```python
# COMMAND ----------
# Bootstrap common project imports

%run ../_bootstrap/NB_Bootstrap
```

Or, when the package is installed:

```python
from fabric_quick_start.config import resolve_environment_config
from fabric_quick_start.orchestration import execute_entity
```

Use one project-approved pattern consistently.

---

## 4.4 Notebook Parameters

Use widgets or job parameters for compact values.

Acceptable widget values:

* entity name
* application name
* group name
* environment code
* load context ID
* correlation ID
* small JSON configuration

Avoid passing large JSON strings through widget default values.

Bad:

```python
dbutils.widgets.text("load_context", very_large_json_payload)
```

Good:

```python
dbutils.widgets.text("load_context_id", "")
```

Then retrieve the full context from BI_Control or another approved runtime location.

---

## 4.5 Notebook Result Contract

Notebooks should return compact structured JSON.

Standard result shape:

```json
{
  "has_error": false,
  "application_name": "Sales",
  "group_name": "BronzeCustomer",
  "entity_name": "Customer",
  "started_at": "2026-07-09T12:00:00Z",
  "ended_at": "2026-07-09T12:01:10Z",
  "duration_seconds": 70,
  "metrics": {
    "rows_read": 1000,
    "rows_inserted": 100,
    "rows_updated": 25,
    "rows_deleted": 0
  },
  "error_details": null
}
```

Failure result shape:

```json
{
  "has_error": true,
  "application_name": "Sales",
  "group_name": "BronzeCustomer",
  "entity_name": "Customer",
  "started_at": "2026-07-09T12:00:00Z",
  "ended_at": "2026-07-09T12:01:10Z",
  "duration_seconds": 70,
  "metrics": {},
  "error_details": {
    "error_type": "ValueError",
    "error_message": "Missing required target table configuration",
    "correlation_id": "abc-123"
  }
}
```

Use:

```python
dbutils.notebook.exit(json.dumps(result))
```

Only return compact results. Do not return large datasets or large context objects.

---

## 4.6 Notebook Error Handling

Notebook errors should include useful context.

Include where possible:

* application name
* group name
* entity name
* load type
* target table
* source object
* correlation ID
* exception type
* concise error message

Do not suppress exceptions silently.

Do not return success when a required entity load failed.

For group-level orchestration, collect all entity results and clearly identify partial failures.

---

# 5. Python Library Standards

## 5.1 Module Design

Shared Python modules should be small and focused.

Good module boundaries:

```text
config.py
load_context.py
metadata_client.py
orchestration.py
execution_result.py
logging_utils.py
delta_merge.py
scd2.py
validation.py
spark_utils.py
```

Avoid large “miscellaneous utility” modules.

---

## 5.2 Function Design

Functions should have clear inputs and outputs.

Good:

```python
def build_table_name(catalog: str, schema: str, table: str) -> str:
    ...
```

Avoid functions that depend on hidden global state.

Bad:

```python
def load_customer():
    # Reads global widgets, global catalog, global Spark state, and hardcoded table names
    ...
```

Better:

```python
def load_entity(
    spark: SparkSession,
    load_context: LoadContext,
    metadata_client: MetadataClient,
) -> ExecutionResult:
    ...
```

---

## 5.3 Type Hints

Use type hints for shared library code.

Example:

```python
from dataclasses import dataclass
from typing import Any


@dataclass
class ExecutionResult:
    has_error: bool
    entity_name: str
    started_at: str
    ended_at: str
    duration_seconds: float
    metrics: dict[str, Any]
    error_details: dict[str, Any] | None
```

---

## 5.4 Dataclasses and Models

Use dataclasses for structured runtime objects.

Examples:

```python
@dataclass
class EntityConfig:
    entity_name: str
    source_name: str
    target_catalog: str
    target_schema: str
    target_table: str
    load_type: str
```

```python
@dataclass
class LoadContext:
    application_name: str
    group_name: str
    entity_name: str
    correlation_id: str
    entity_config: EntityConfig
```

Avoid passing deeply nested dictionaries throughout the code when a structured model would be clearer.

---

## 5.5 Avoid Direct `dbutils` Usage in Low-Level Code

Low-level reusable Python functions should not directly depend on `dbutils`.

Bad:

```python
def get_secret():
    return dbutils.secrets.get("scope", "key")
```

Better:

```python
class SecretProvider:
    def get_secret(self, scope: str, key: str) -> str:
        ...
```

Then provide a Databricks-specific implementation at the edge of the application.

This makes library code easier to test.

---

## 5.6 Separate Pure Logic from Spark I/O

Where possible, separate:

* pure transformation logic
* Spark DataFrame operations
* table reads/writes
* external system calls

This improves testability.

Example:

```python
def calculate_effective_parallelism(max_parallel_entities: int, entity_count: int) -> int:
    return min(max_parallel_entities, entity_count)
```

This can be tested without Spark.

---

# 6. Configuration Standards

## 6.1 Configuration Sources

Use approved configuration sources only.

Preferred order:

1. Databricks Bundle variables for deployment-time configuration.
2. Databricks job parameters for runtime job configuration.
3. BI_Control metadata for entity/load configuration.
4. Databricks secrets for sensitive values.
5. Environment variables for CI/CD or local test context.
6. Approved config files for non-sensitive static defaults.

---

## 6.2 Environment Names

Use clear environment identifiers.

Examples:

```text
dev
qa
prod
```

Avoid mixing inconsistent values such as:

```text
DEV
Development
sandbox
lower
test
```

Unless explicitly required, normalize environment names early.

---

## 6.3 Catalog and Schema Resolution

Do not hardcode catalog names in reusable logic.

Bad:

```python
target_table = "wfc_dev_silver.customer"
```

Good:

```python
target_table = f"{catalog}.{schema}.{table}"
```

Better:

```python
target_table = build_table_name(
    catalog=config.target_catalog,
    schema=entity_config.target_schema,
    table=entity_config.target_table,
)
```

---

# 7. Unity Catalog Standards

## 7.1 Fully Qualified Names

Use fully qualified Unity Catalog names for tables and views:

```text
<catalog>.<schema>.<object>
```

Example:

```python
spark.table(f"{catalog}.{schema}.{table_name}")
```

---

## 7.2 Identifier Validation

When building SQL dynamically, validate identifiers.

Bad:

```python
spark.sql(f"SELECT * FROM {user_input}")
```

Better:

```python
validate_identifier(catalog)
validate_identifier(schema)
validate_identifier(table)

spark.sql(f"SELECT * FROM {catalog}.{schema}.{table}")
```

Identifier validation should reject unexpected characters.

---

## 7.3 Managed Tables

Use Unity Catalog managed tables unless there is a clear approved reason to use external tables.

Do not manually manage physical storage paths for managed tables.

---

## 7.4 Volumes

Use Unity Catalog Volumes for managed landing, logs, and file-based exchange where appropriate.

Example path format:

```text
/Volumes/<catalog>/<schema>/<volume>/<path>
```

Do not hardcode volume paths in business logic.

Resolve them from configuration or metadata.

---

# 8. SQL Standards

## 8.1 Dynamic SQL

Dynamic SQL must be used carefully.

Validate object names before string interpolation.

Parameterize values where possible.

Do not concatenate untrusted values directly into SQL.

---

## 8.2 SQL Formatting

Use readable SQL formatting.

Good:

```sql
SELECT
    customer_id,
    customer_name,
    modified_at
FROM source_customer
WHERE modified_at > :watermark
```

Avoid compressed SQL.

---

## 8.3 Column Naming

Use consistent column names for technical metadata.

Recommended SCD columns:

```text
scdRowKey
scdSourceSystem
scdCurrentFlag
scdDeletedFlag
scdEffectiveFrom
scdEffectiveTo
scdVersion
scdCorrelationId
scdHash
```

Avoid introducing alternate names for the same concept unless required by the target model.

---

# 9. Delta Table Standards

## 9.1 Delta Merge

Delta merge logic should be implemented in reusable Python library code.

Do not duplicate merge logic across entity notebooks.

Merge functions should support:

* source DataFrame
* target table name
* business key columns
* technical columns
* insert/update/delete behavior
* metrics capture
* error handling

---

## 9.2 SCD Type 1 and Type 2

SCD behavior must be explicit.

Do not infer SCD type from table name.

SCD configuration should come from metadata.

Recommended metadata fields:

```text
load_type
business_key_columns
change_detection_columns
effective_from_column
deleted_flag_column
source_system
```

---

## 9.3 Row Hashing

Hash logic must be deterministic.

Rules:

* Use a stable column order.
* Normalize null handling.
* Normalize data types where needed.
* Exclude technical columns unless explicitly required.
* Document included columns.

---

## 9.4 Optimization

Do not add table optimization logic randomly into business notebooks.

Optimization should be handled by a separate maintenance process, job, or clearly defined post-load step.

Optimization strategy should consider:

* table size
* query patterns
* update frequency
* partitioning
* liquid clustering
* ZORDER where applicable
* serverless compatibility

---

# 10. Orchestration Standards

## 10.1 Standard Orchestration Flow

The standard flow is:

```text
JB_NB_Master
  -> NB_BI_ExecuteApplication
      -> NB_BI_ExecuteGroupOfEntities
          -> NB_BI_LoadEntity
              -> workload notebook or shared Python function
```

---

## 10.2 `NB_BI_ExecuteApplication`

Responsibilities:

* receive application name
* retrieve application groups from BI_Control
* execute groups in sequence
* aggregate group results
* return application-level result

It should not contain entity-specific business logic.

---

## 10.3 `NB_BI_ExecuteGroupOfEntities`

Responsibilities:

* receive group context
* retrieve or receive entity list
* determine effective parallelism
* execute entities in parallel where configured
* aggregate entity results
* identify failed entities
* return group-level result

Example:

```python
effective_parallelism = min(max_parallel_entities, len(entities))
```

Handle empty entity lists explicitly.

---

## 10.4 `NB_BI_LoadEntity`

Responsibilities:

* receive entity identifier or load context ID
* retrieve entity load context
* validate configuration
* call entity-specific workload logic
* update execution status
* return entity-level result

It should not decide global orchestration sequence.

---

## 10.5 Failure Handling

Each orchestration level must clearly define failure behavior.

Questions to answer in code and documentation:

* Should one failed entity stop the whole group?
* Should the group complete remaining entities and then fail?
* Should application execution stop on first failed group?
* Are retries handled by Databricks Jobs, orchestration code, or both?

Do not hide partial failures.

---

# 11. BI_Control Standards

## 11.1 BI_Control Role

BI_Control is responsible for metadata-driven orchestration.

**Storage**: Delta tables in the `control` schema of the environment-bound Unity Catalog (e.g., `wfc_dev_bronze.control.*`)

**Access Pattern**: Use `NB_BI_BIControlConnector` notebook (located in `./notebooks/control/`)

It contains:

* **meta_EntityHierarchy**: Application → LoadEntity → StagingPhase hierarchy
* **meta_Parameters**: Configuration parameters with inheritance rules
* **meta_IngestionTableMapping**: Source-to-target table mappings
* **meta_IngestionColumnMapping**: Column-level schema and business key definitions
* **state_EntityHierarchyWatermarks**: High-water marks per entity
* **state_ExecutionLogs**: Execution history and status tracking

---

## 11.2 API Boundary

Use a clean API boundary between Databricks notebooks and BI_Control.

BI_Control metadata is stored in **Delta tables** in the `control` schema of the environment-bound Unity Catalog.

Databricks orchestration should use the **`NB_BI_BIControlConnector`** notebook (via `%run`) to access metadata.

Do not scatter direct Delta table queries to BI_Control across many notebooks.

Prefer the centralized connector pattern.

Example:

```python
# %run ../control/NB_BI_BIControlConnector

# Use the connector object
load_groups = connector.get_load_groups(application_name, correlation_id, job_name)
load_context = connector.get_load_context(entity_name, application_name, correlation_id, job_name)
connector.write_watermark(node_id, watermark_value)
```

---

## 11.3 Metadata Changes

When code changes require metadata changes, document them.

A pull request should mention:

* new metadata fields
* changed metadata semantics
* required seed data changes
* migration scripts
* backward compatibility impact

---

# 12. Logging and Metrics Standards

## 12.1 Logging Requirements

Every load should log:

* application name
* group name
* entity name
* correlation ID
* start time
* end time
* duration
* status
* target object
* source object where applicable
* row counts where available
* error details where applicable

---

## 12.2 Correlation ID

Every orchestration run should have a correlation ID.

Pass the correlation ID through:

```text
Application -> Group -> Entity -> Workload
```

Use it in logs, errors, and result payloads.

---

## 12.3 Metrics

Capture metrics where practical:

* rows read
* rows inserted
* rows updated
* rows deleted
* rows unchanged
* rows rejected
* source file count
* target table version
* execution duration

Do not rely only on print statements.

---

## 12.4 Print Statements

Print statements are acceptable for notebook readability, but they are not a substitute for structured logging.

Avoid printing:

* secrets
* connection strings
* access tokens
* full credentials
* large payloads
* large DataFrame contents

---

# 13. Security Standards

## 13.1 Secrets

Never commit secrets.

Do not commit:

* passwords
* tokens
* PATs
* service principal secrets
* connection strings with credentials
* private keys
* SAS tokens
* OAuth refresh tokens

Use:

* Databricks secrets
* Azure Key Vault-backed secret scopes
* GitHub Actions secrets
* approved CI/CD secret management

---

## 13.2 Sensitive Logging

Do not log secrets or sensitive values.

Bad:

```python
print(connection_string)
```

Good:

```python
print("Connection string resolved from secret scope.")
```

---

## 13.3 Access Control

Access control should be managed through Unity Catalog grants, Databricks permissions, deployment automation, or approved admin processes.

Do not embed authorization logic in notebooks unless explicitly required by the architecture.

---

# 14. Databricks Asset Bundle Standards

## 14.1 Bundle Entry Point

Use `databricks.yml` as the bundle entry point.

Resources should be organized under `resources/`.

Example:

```text
resources/
  jobs/
  variables/
  permissions/
```

---

## 14.2 Targets

Use separate targets for environments.

Example:

```yaml
targets:
  dev:
    mode: development

  qa:
    mode: production

  prod:
    mode: production
```

Use target-specific overrides for environment-specific settings.

---

## 14.3 Job Resources

Jobs should be defined as source-controlled bundle resources.

Do not manually create long-lived jobs in the Databricks UI when they should be part of deployment.

---

## 14.4 Validation

Before deployment, validate bundles.

Typical commands:

```bash
databricks bundle validate -t dev
databricks bundle validate -t qa
databricks bundle validate -t prod
```

Deployment commands should be documented in `docs/deployment.md`.

---

# 15. Testing Standards

## 15.1 Test Framework

Use `pytest`.

Test files should be under `tests/`.

Example:

```text
tests/
  test_orchestration.py
  test_load_context.py
  test_config.py
  test_validation.py
  test_scd2.py
```

---

## 15.2 Unit Tests

Prefer unit tests for pure logic.

Good candidates:

* effective parallelism calculation
* load context parsing
* result aggregation
* configuration resolution
* identifier validation
* hash column selection
* metadata mapping
* error result creation

---

## 15.3 Spark Tests

Spark tests should be isolated and small.

Use small input datasets.

Avoid tests that require external data sources unless marked as integration tests.

---

## 15.4 Databricks Integration Tests

Tests that require a live Databricks workspace should be separated from ordinary unit tests.

Mark them clearly.

Example:

```python
@pytest.mark.integration
def test_databricks_connection():
    ...
```

Do not require integration tests to run on every local developer machine by default.

---

## 15.5 Mocking Databricks Dependencies

Mock Databricks-specific dependencies in ordinary tests.

Mock:

* `dbutils`
* widgets
* secrets
* notebook exit
* task values
* external JDBC connections
* BI_Control clients

---

# 16. Error Handling Standards

## 16.1 Exceptions

Use exceptions for unexpected failures.

Use validation errors for invalid configuration.

Do not hide errors with broad `except Exception` blocks unless the exception is logged and represented in the structured result.

Bad:

```python
try:
    run_load()
except Exception:
    pass
```

Good:

```python
try:
    run_load()
except Exception as exc:
    result = ExecutionResult.from_exception(
        exc=exc,
        entity_name=entity_name,
        correlation_id=correlation_id,
    )
    logger.exception("Entity load failed")
    raise
```

At orchestration aggregation levels, it may be acceptable to collect failures instead of immediately raising, but the final result must clearly indicate failure.

---

## 16.2 Error Details

Error details should include:

```json
{
  "error_type": "ValueError",
  "error_message": "Missing target table",
  "correlation_id": "abc-123"
}
```

Avoid returning huge stack traces through notebook results.

Store full diagnostics in logs if needed.

---

# 17. Data Quality Standards

## 17.1 Validation

Validate important assumptions explicitly.

Examples:

* required columns exist
* business keys are not null
* duplicate keys are handled
* schema matches expected metadata
* source data is readable
* target table exists where required
* target schema is compatible
* watermark column exists for incremental loads

---

## 17.2 Reject Handling

If records are rejected, capture:

* entity name
* rejection reason
* rejected row count
* correlation ID
* processing timestamp

Do not silently drop invalid records.

---

# 18. Pull Request Standards

## 18.1 PR Description

Every meaningful PR should include:

```md
## Summary

Describe what changed.

## Reason

Explain why the change was needed.

## Testing

Describe how this was tested.

## Databricks Deployment Impact

Mention bundle/job/notebook/deployment changes.

## BI_Control Impact

Mention metadata/schema/control table impact.

## Risks and Assumptions

List known risks or assumptions.
```

---

## 18.2 PR Review Checklist

Reviewers should check:

* no secrets committed
* no hardcoded environment values
* no duplicated notebook logic
* notebooks remain thin
* shared library code has tests where practical
* bundle resources validate
* BI_Control impact is documented
* Unity Catalog object names are handled consistently
* error handling is clear
* logging and metrics are adequate
* deployment impact is clear

---

# 19. Documentation Standards

## 19.1 Required Documentation

Maintain the following documents:

```text
docs/architecture.md
docs/orchestration.md
docs/deployment.md
docs/coding-standards.md
docs/runbook.md
```

---

## 19.2 Documentation Updates

Update documentation when changing:

* orchestration behavior
* load context structure
* BI_Control metadata contract
* deployment process
* job structure
* environment configuration
* security model
* table naming conventions
* error handling approach

---

# 20. Code Comments

## 20.1 Comments Should Explain Why

Comments should explain reasoning, not repeat obvious code.

Bad:

```python
# Increment i by 1
i += 1
```

Good:

```python
# Databricks widget defaults are size-limited, so only the context ID is passed.
load_context_id = dbutils.widgets.get("load_context_id")
```

---

## 20.2 Avoid Stale Comments

Update comments when changing code.

Remove comments that no longer match behavior.

---

# 21. Formatting and Style

## 21.1 Python Formatting

Use consistent Python formatting.

Recommended tools:

* `black`
* `ruff`
* `pytest`

Recommended checks:

```bash
python -m pytest
ruff check .
black --check .
```

If the project does not use these tools yet, introduce them deliberately rather than casually in unrelated PRs.

---

## 21.2 Line Length

Prefer readable line lengths.

Avoid extremely long SQL strings or deeply nested expressions.

Use helper functions for clarity.

---

# 22. Anti-Patterns

Avoid these patterns:

```python
# Hardcoded catalog
spark.table("wfc_dev_silver.customer")
```

```python
# Duplicated helper in every notebook
def find_repo_root():
    ...
```

```python
# Large JSON passed through widget default
dbutils.widgets.text("payload", massive_json)
```

```python
# Secrets printed to logs
print(password)
```

```python
# Business logic embedded in master orchestration notebook
if entity_name == "Customer":
    run_customer_logic()
```

```python
# Silent failure
try:
    execute_entity()
except Exception:
    pass
```

```python
# Environment-specific path
"/Workspace/Users/val/project/notebooks"
```

---

# 23. Preferred Patterns

Use these patterns:

```python
# Fully qualified table name from config
target_table = build_table_name(catalog, schema, table)
```

```python
# Compact notebook input
load_context_id = dbutils.widgets.get("load_context_id")
```

```python
# Metadata-driven entity execution
load_context = metadata_client.get_load_context(load_context_id)
```

```python
# Shared library call
result = load_entity(spark=spark, load_context=load_context)
```

```python
# Structured notebook result
dbutils.notebook.exit(json.dumps(result.to_dict()))
```

```python
# Safe parallelism
effective_parallelism = min(max_parallel_entities, len(entities))
```

---

# 24. Final Rule

When in doubt, prefer the option that is:

1. More explicit.
2. Easier to test.
3. Easier to deploy repeatedly.
4. Less dependent on manual Databricks UI configuration.
5. More aligned with BI_Control metadata.
6. Safer across DEV, QA, and PROD.
