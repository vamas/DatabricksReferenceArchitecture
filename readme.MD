# Wayfinder Databricks Reference Architecture

## Overview

This repository contains a production-ready Databricks data engineering solution implementing:

- **Metadata-driven orchestration** using BI_Control (Delta tables)
- **Medallion architecture** (Landing → Bronze → Silver → Gold)
- **Environment-agnostic code** (DEV / QA / PROD promotion)
- **Databricks Asset Bundle deployment**
- **Unity Catalog integration**
- **SCD Type 1/2 pattern support**

## Project Structure

```
.
├── databricks.yml              # Asset Bundle configuration
├── resources/
│   └── jobs.yml                # Job definitions
├── config/
│   ├── dev.yaml                # DEV environment config
│   ├── qa.yaml                 # QA environment config
│   └── prod.yaml               # PROD environment config
├── notebooks/
│   ├── control/                # BI_Control connector (Delta tables)
│   ├── orchestration/          # Application/Group/Entity executors
│   ├── silver/                 # Staging notebooks
│   └── setup/                  # Metadata initialization
├── src/
│   └── data_platform/          # Shared Python libraries
├── libs/
│   └── *.whl                   # External dependencies
└── docs/
    ├── architecture.md         # Architecture documentation
    ├── coding-standards.md     # Coding standards
    └── deployment.md           # Deployment guide
```

## Quick Start

### Prerequisites

1. Install Databricks CLI:
   ```bash
   pip install databricks-cli
   ```

2. Configure authentication:
   ```bash
   databricks configure --profile dev
   ```

3. Update workspace URLs in `databricks.yml`

### Deploy to DEV

```bash
# Validate configuration
databricks bundle validate -t dev

# Deploy bundle
databricks bundle deploy -t dev

# Run metadata setup (first time only)
databricks bundle run setup_environment_job -t dev

# Execute application
databricks bundle run execute_application_job -t dev \
  --params application_name="SilverLoad"
```

## Documentation

- **[Architecture](./docs/architecture.md)**: System design and data flow
- **[Deployment Guide](./docs/deployment.md)**: Step-by-step deployment instructions
- **[Coding Standards](./docs/coding-standards.md)**: Development guidelines
- **[Agent Instructions](./AGENTS.md)**: AI assistant context

## Key Features

### BI_Control Metadata

- **Storage**: Delta tables in Unity Catalog `control` schema
- **Access**: Via `NB_BI_BIControlConnector` notebook
- **Tables**: 
  - `meta_EntityHierarchy`: Entity dependencies and hierarchy
  - `meta_Parameters`: Configuration with inheritance
  - `state_EntityHierarchyWatermarks`: High-water marks

### Orchestration Pattern

```
NB_BI_ExecuteApplication
  └─→ NB_BI_ExecuteGroupOfEntities (parallel execution)
       └─→ NB_BI_LoadEntity (per entity)
            ├─→ Staging Phases (0-N)
            └─→ Load Phase (SCD merge)
```

### Environment Promotion

Same code, different configuration:

```
DEV (wfc_dev_bronze)   →   QA (wfc_qa_bronze)   →   PROD (wfc_prod_bronze)
```

## Contributing

1. Create feature branch from `dev`
2. Follow coding standards in `docs/coding-standards.md`
3. Test in DEV environment
4. Create PR with clear description
5. Deploy to QA after approval
6. Deploy to PROD after QA validation

## Support

For questions or issues:
- Review documentation in `./docs/`
- Check deployment guide for troubleshooting
- Contact the data engineering team
