# Deployment Guide

## Overview

This project uses **Databricks Asset Bundles** for declarative infrastructure deployment across DEV, QA, and PROD environments.

---

## Prerequisites

### 1. Databricks CLI

Install the Databricks CLI (version 0.213.0 or later):

```bash
# Using pip
pip install databricks-cli

# Or using Homebrew (macOS)
brew install databricks

# Verify installation
databricks --version
```

### 2. Authentication

Configure authentication for each environment:

```bash
# Configure DEV
databricks configure --profile dev
# Enter host: https://YOUR_DEV_WORKSPACE.azuredatabricks.net
# Enter token: <your-personal-access-token>

# Configure QA
databricks configure --profile qa

# Configure PROD
databricks configure --profile prod
```

**Alternative**: Use Azure CLI authentication:

```bash
databricks auth login --host https://YOUR_WORKSPACE.azuredatabricks.net
```

### 3. Update Workspace URLs

Edit `databricks.yml` and replace placeholder workspace URLs:

```yaml
targets:
  dev:
    workspace:
      host: https://YOUR_DEV_WORKSPACE.azuredatabricks.net
  qa:
    workspace:
      host: https://YOUR_QA_WORKSPACE.azuredatabricks.net
  prod:
    workspace:
      host: https://YOUR_PROD_WORKSPACE.azuredatabricks.net
```

---

## Bundle Commands

### Validate Configuration

Validate bundle configuration before deployment:

```bash
# Validate DEV
databricks bundle validate -t dev

# Validate QA
databricks bundle validate -t qa

# Validate PROD
databricks bundle validate -t prod
```

### Deploy Bundle

Deploy the bundle to an environment:

```bash
# Deploy to DEV
databricks bundle deploy -t dev

# Deploy to QA
databricks bundle deploy -t qa

# Deploy to PROD
databricks bundle deploy -t prod
```

**What Gets Deployed**:
- All notebooks in `./notebooks/` directory
- All Python libraries in `./src/`
- All wheel files in `./libs/`
- Job definitions from `./resources/jobs.yml`
- Workspace files to `/Workspace/.bundle/wayfinder_data_platform/{environment}/`

### Run Deployed Jobs

After deployment, run jobs:

```bash
# Run with default parameters
databricks bundle run execute_application_job -t dev

# Run with custom parameters
databricks bundle run execute_application_job -t dev \
  --params application_name="SilverLoad" \
  --params correlation_id="$(uuidgen)"

# Run ad-hoc entity load
databricks bundle run load_entity_adhoc_job -t dev \
  --params load_context='{"global_context": {...}}'
```

### Destroy Bundle

Remove all bundle-managed resources:

```bash
# Destroy DEV deployment
databricks bundle destroy -t dev

# Destroy QA deployment
databricks bundle destroy -t qa
```

⚠️ **Warning**: This will delete all jobs, notebooks, and resources managed by the bundle.

---

## Initial Setup Workflow

### First-Time Deployment

1. **Create Unity Catalog Resources** (if not already created):
   ```bash
   # Manually create catalogs in Databricks UI or via SQL:
   # CREATE CATALOG IF NOT EXISTS wfc_dev_bronze;
   # CREATE CATALOG IF NOT EXISTS wfc_qa_bronze;
   # CREATE CATALOG IF NOT EXISTS wfc_prod_bronze;
   ```

2. **Upload External Libraries**:
   ```bash
   # Upload fabric_quick_start wheel to Unity Catalog Volume
   # Target path: /Volumes/{catalog}/control/libs/fabric_quick_start-0.3.6-py3-none-any.whl
   ```

3. **Deploy Bundle**:
   ```bash
   databricks bundle deploy -t dev
   ```

4. **Run Metadata Setup Job**:
   ```bash
   databricks bundle run setup_metadata_job -t dev
   ```

5. **Populate BI_Control Metadata**:
   - Run `./notebooks/setup/2_setup_applications.ipynb` manually to populate entity hierarchy and parameters
   - Or load metadata via SQL scripts

6. **Test Application Execution**:
   ```bash
   databricks bundle run execute_application_job -t dev \
     --params application_name="SilverLoad"
   ```

---

## Environment Promotion Workflow

### DEV → QA → PROD

1. **Develop and Test in DEV**:
   ```bash
   # Deploy to DEV
   databricks bundle deploy -t dev
   
   # Run tests
   databricks bundle run execute_application_job -t dev
   
   # Validate results in Unity Catalog (wfc_dev_bronze)
   ```

2. **Promote to QA**:
   ```bash
   # Create PR from dev branch to qa branch
   # After PR approval and merge:
   
   git checkout qa
   git pull
   
   # Deploy to QA
   databricks bundle deploy -t qa
   
   # Run smoke tests
   databricks bundle run execute_application_job -t qa
   ```

3. **Promote to PROD**:
   ```bash
   # Create PR from qa branch to main branch
   # After PR approval and merge:
   
   git checkout main
   git pull
   
   # Deploy to PROD
   databricks bundle deploy -t prod
   ```

---

## CI/CD Integration

### GitHub Actions Example

Create `.github/workflows/deploy.yml`:

```yaml
name: Deploy Databricks Bundle

on:
  push:
    branches:
      - dev
      - qa
      - main

jobs:
  deploy:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      
      - name: Set up Python
        uses: actions/setup-python@v4
        with:
          python-version: '3.10'
      
      - name: Install Databricks CLI
        run: pip install databricks-cli
      
      - name: Determine target environment
        id: target
        run: |
          if [[ "${{ github.ref }}" == "refs/heads/main" ]]; then
            echo "environment=prod" >> $GITHUB_OUTPUT
          elif [[ "${{ github.ref }}" == "refs/heads/qa" ]]; then
            echo "environment=qa" >> $GITHUB_OUTPUT
          else
            echo "environment=dev" >> $GITHUB_OUTPUT
          fi
      
      - name: Validate Bundle
        env:
          DATABRICKS_HOST: ${{ secrets[format('DATABRICKS_HOST_{0}', steps.target.outputs.environment)] }}
          DATABRICKS_TOKEN: ${{ secrets[format('DATABRICKS_TOKEN_{0}', steps.target.outputs.environment)] }}
        run: |
          databricks bundle validate -t ${{ steps.target.outputs.environment }}
      
      - name: Deploy Bundle
        env:
          DATABRICKS_HOST: ${{ secrets[format('DATABRICKS_HOST_{0}', steps.target.outputs.environment)] }}
          DATABRICKS_TOKEN: ${{ secrets[format('DATABRICKS_TOKEN_{0}', steps.target.outputs.environment)] }}
        run: |
          databricks bundle deploy -t ${{ steps.target.outputs.environment }}
```

**Required GitHub Secrets**:
- `DATABRICKS_HOST_DEV` / `DATABRICKS_TOKEN_DEV`
- `DATABRICKS_HOST_QA` / `DATABRICKS_TOKEN_QA`
- `DATABRICKS_HOST_PROD` / `DATABRICKS_TOKEN_PROD`

---

## Troubleshooting

### Common Issues

#### 1. Authentication Errors

```
Error: failed to authenticate
```

**Solution**: Verify authentication configuration:
```bash
databricks auth env -t dev
databricks bundle validate -t dev
```

#### 2. Permission Errors

```
Error: permission denied
```

**Solution**: Ensure service principal or user has:
- Workspace access
- Unity Catalog permissions (USE CATALOG, CREATE SCHEMA, etc.)
- Cluster creation permissions

#### 3. Library Not Found

```
Error: Library not found: fabric_quick_start-0.3.6-py3-none-any.whl
```

**Solution**: 
1. Verify library exists in Unity Catalog Volume
2. Check path in `config/{environment}.yaml`
3. Update `resources/jobs.yml` library reference

#### 4. Job Already Exists

```
Error: job with name already exists
```

**Solution**: 
- Option 1: Delete existing job manually
- Option 2: Add unique suffix in `resources/jobs.yml`

#### 5. Validation Failures

```bash
# Get detailed validation output
databricks bundle validate -t dev --debug

# Check bundle structure
tree -L 3 .
```

---

## Bundle Structure

```
.
├── databricks.yml              # Main bundle configuration
├── resources/
│   └── jobs.yml                # Job definitions
├── config/
│   ├── dev.yaml                # DEV environment config
│   ├── qa.yaml                 # QA environment config
│   └── prod.yaml               # PROD environment config
├── notebooks/
│   ├── control/                # BI_Control connector
│   ├── orchestration/          # Orchestration notebooks
│   ├── silver/                 # Staging notebooks
│   └── setup/                  # Metadata setup
├── src/
│   └── data_platform/          # Shared Python libraries
└── libs/
    └── fabric_quick_start-*.whl # External dependencies
```

---

## Best Practices

### 1. Use Mode Appropriately

- **Development mode** (`dev`): 
  - Faster deployment
  - Workspace isolation
  - Personal development environments
  
- **Production mode** (`qa`, `prod`):
  - Validation and safety checks
  - Idempotent deployments
  - Shared team environments

### 2. Version Control

- **Always commit `databricks.yml` and `resources/`** to Git
- **Never commit** workspace-specific credentials
- **Tag releases** for production deployments

### 3. Testing Before Production

- **Always deploy to DEV first**
- **Run integration tests in QA**
- **Require code review for PROD deployments**

### 4. Monitoring

- Monitor job execution via Databricks UI
- Set up email/webhook notifications
- Review job metrics and logs regularly

### 5. Rollback Strategy

```bash
# Revert to previous Git commit
git revert HEAD
git push

# Redeploy previous version
databricks bundle deploy -t prod
```

---

## References

- [Databricks Asset Bundles Documentation](https://docs.databricks.com/en/dev-tools/bundles/)
- [Databricks CLI Reference](https://docs.databricks.com/en/dev-tools/cli/)
- [Unity Catalog Best Practices](https://docs.databricks.com/en/data-governance/unity-catalog/best-practices.html)
