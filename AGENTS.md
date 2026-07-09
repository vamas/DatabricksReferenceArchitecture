# Agent Instructions for Databricks Data Engineering Project

## Project Context

This repository contains a Databricks data engineering solution using:

- Azure Databricks
- Unity Catalog
- Databricks Declarative Automation Bundles / Asset Bundles
- GitHub source control
- Databricks Jobs for orchestration
- Python shared libraries
- Source-format notebooks
- **BI_Control metadata-driven orchestration** (Delta tables in `control` schema)
- DEV / QA / PROD environment promotion

The solution follows a medallion-style architecture:

- Landing / Raw
- Bronze
- Silver
- Gold
- **BI_Control metadata and control logic** (Delta tables: `meta_EntityHierarchy`, `meta_Parameters`, `state_EntityHierarchyWatermarks`, etc.)

## BI_Control Storage

BI_Control metadata is stored in **Delta tables** in the `control` schema of the environment-bound Unity Catalog.

Example: `wfc_dev_bronze.control.meta_EntityHierarchy`

Access via the `NB_BI_BIControlConnector` notebook (`./notebooks/control/NB_BI_BIControlConnector.py`).

**Do not query BI_Control tables directly**. Use the connector's methods:
- `connector.get_load_groups(application_name, correlation_id, job_name)`
- `connector.get_load_context(entity_name, application_name, correlation_id, job_name)`
- `connector.write_watermark(node_id, watermark_value)`

## Core Architecture Rules

Do not create ad-hoc one-off orchestration logic unless explicitly requested.

Prefer reusable Python library functions over repeated notebook code.

Keep notebooks thin. Notebooks should orchestrate, read configuration, call library functions, and exit with structured results.

All environment-specific values must come from configuration, Databricks Bundle variables, job parameters, widgets, secrets, or BI_Control metadata. Do not hardcode catalog names, schema names, workspace paths, secret names, server names, or environment names in business logic.

Use Unity Catalog object naming consistently:

```text
<catalog>.<schema>.<table>