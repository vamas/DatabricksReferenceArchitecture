# CLAUDE.md — Databricks Reference Architecture

Wayfinder Databricks Reference Architecture: a metadata-driven, environment-agnostic data engineering platform on Azure Databricks using a medallion architecture. All orchestration behavior is driven by **BI_Control** Delta tables — not hardcoded logic.

**Stack**: Python 3.11 · Azure Databricks · Unity Catalog · Delta Lake · Databricks Asset Bundles (DAB) · pytest

---

## Essential Commands

```bash
# Run unit tests
pytest

# Run a specific test file
pytest tests/test_candidate_guard_transformer.py -v

# Databricks Asset Bundle: validate / deploy / run
databricks bundle validate --target dev
databricks bundle deploy --target dev
databricks bundle run execute_application_job --target dev

# Target options: dev | qa | prod
```

---

## Project Structure

```
notebooks/
  orchestration/    # NB_BI_ExecuteApplication → NB_BI_ExecuteGroupOfEntities → NB_BI_LoadEntity
  control/          # NB_BI_BIControlConnector — the ONLY gateway to BI_Control metadata
  silver/           # Staging notebooks (NB_BI_Stage_Silver_*)
  setup/            # One-time setup: Unity Catalog, metadata tables, applications
src/
  spark_quick_start/  # Core library: orchestration, logging, adapters, Delta utils, models
  data_platform/      # runtime_config.py — env-agnostic config resolution
tests/              # pytest unit tests — no live Databricks required
config/             # dev.yaml / qa.yaml / prod.yaml — environment variable sets
resources/          # jobs.yml — DAB job definitions
databricks.yml      # DAB entry point (targets: dev, qa, prod)
libs/               # fabric_quick_start-*.whl — pre-built SCD + DQ framework
docs/               # Architecture, coding standards, deployment, testing guides
```

---

## Architecture

### Medallion Layers

**Landing/Raw** → **Bronze** (append-only Delta, schema validation) → **Silver** (SCD merge via multi-phase staging) → **Gold** (aggregates/dimensions)

**BI_Control** (`{catalog}.control.*`) is the metadata brain — it controls entity grouping, load order, SCD behavior, watermarks, and execution logging.

### Orchestration Chain

```
NB_BI_ExecuteApplication
  └─ %run NB_BI_BIControlConnector            ← ONLY way to access BI_Control
  └─ NB_BI_ExecuteGroupOfEntities (ThreadPoolExecutor — parallel per group)
       └─ NB_BI_LoadEntity
            └─ NB_BI_Stage_Silver_* (0..N staging phases, sequential)
            └─ SCD merge (fabric_quick_start lib)
            └─ write_watermark()
```

### BI_Control Access — Critical Rule

**Never query BI_Control Delta tables directly.** Always use `NB_BI_BIControlConnector` (loaded via `%run`):

```python
connector.get_load_groups(application_name, correlation_id, job_name)
connector.get_load_context(entity_name, application_name, correlation_id, job_name)
connector.write_watermark(node_id, watermark_value)
```

### Environment Config Resolution (priority order)

Widget → `config/{env}.yaml` → Spark conf → env var → hardcoded default

Implemented in `src/data_platform/runtime_config/runtime_config.py`. Use this — never resolve env manually.

**Catalog names** (for reference only — never hardcode in logic):

| Target | Catalog |
|--------|---------|
| dev | `wfc_dev_bronze` |
| qa | `wfc_qa_bronze` |
| prod | `wfc_prod_bronze` |

---

## Core Rules

### Notebooks

- Follow the **7-phase structure**: bootstrap → imports → parameters → config → validation → execution → `dbutils.notebook.exit(json.dumps(result))`
- Stay **thin**: orchestrate and delegate to `src/` — no business logic in notebooks
- Exit with **compact structured JSON** only; never write large JSON to widget defaults
- Never hardcode catalog names, schema names, workspace paths, secret names, or environment names
- Pass `correlation_id` through every notebook call for end-to-end tracing

### Python Libraries (`src/`)

- **Separate pure logic from Spark I/O** — makes unit testing possible without a cluster
- **Never call `dbutils` directly** in low-level library functions — wrap it behind an adapter in `src/spark_quick_start/adapters/`
- Use **typed function signatures** throughout
- Maintain clear module boundaries: `configuration` / `orchestration` / `logging` / `metadata` / `transformations` / `delta_merge` / `validation` / `utilities`
- Write pytest unit tests for all pure logic

### Always

- Unity Catalog names: always fully qualified — `{catalog}.{schema}.{table}`
- Resolve all environment values from `runtime_config`, DAB variables, widgets, secrets, or BI_Control
- Write **idempotent** notebooks and DAB resources
- Use explicit error handling; structured error details in JSON results
- Keep PRs small and focused

---

## Testing Standards

**Framework**: pytest · `testpaths = tests` · pattern `test_*.py` (see `pytest.ini`)

**Non-negotiable**: unit tests must NOT require a live Databricks workspace.

**What to mock**: `dbutils`, secrets, widgets, task values, external connections, BI_Control connector.

**Spark fixture pattern** (Spark Connect / serverless compatible):
```python
spark = SparkSession.getActiveSession() or SparkSession.builder.master("local").getOrCreate()
```

**Per-file bootstrap** — add this to every test file (do not rely on editable install):
```python
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
```

**Namespace**: import from `spark_quick_start.*` (not legacy paths).

**Edge cases to cover**: missing metadata, empty entity list, failed notebook, partial group failure, invalid config, missing watermark, schema mismatch.

**Integration tests**: mark with `@pytest.mark.integration` — keep separate from unit tests.

---

## DAB Deployment

- Entry point: `databricks.yml` — includes `resources/*.yml`
- All targets point to `adb-7405618060580903.3.azuredatabricks.net`
- Environment-specific config flows through DAB `variables` and `target` overrides
- Sync excludes: `.git`, `.github`, `docs`, `pytest.ini`, `temp.json`
- Jobs in `resources/jobs.yml`:
  - `execute_application_job` — main orchestration (serverless, no timeout)
  - `setup_environment_job` — one-time environment initialisation (4 sequential tasks)

---

## Anti-Patterns

| Anti-Pattern | Correct Approach |
|---|---|
| Hardcode `wfc_dev_bronze` in logic | Resolve catalog from `runtime_config` or DAB variable |
| Hardcode workspace paths | Use DAB variables or `config/{env}.yaml` |
| Duplicate bootstrap across notebooks | Shared bootstrap via `src/` |
| Store secrets in code | Databricks Secret Scopes / Azure Key Vault |
| Large JSON as widget default | Pass identifiers; retrieve context from BI_Control |
| Business logic in orchestration notebooks | Move to `src/spark_quick_start/` |
| Query BI_Control Delta tables directly | Use `NB_BI_BIControlConnector` connector methods |
| Call `dbutils` in low-level library code | Wrap behind adapter in `src/spark_quick_start/adapters/` |
| Skip `correlation_id` propagation | Pass it through every layer of the orchestration stack |
| Silent failures | Raise typed exceptions; capture structured error details in JSON results |

---

## When Proposing Changes

Always include:

1. **Files changed** and why
2. **Validation / test steps**
3. **DAB deployment impact** — does the bundle need re-deploying?
4. **Risks or assumptions**

---

## Key Reference Docs

| Document | Purpose |
|---|---|
| `docs/architecture.md` | Full system design, medallion layers, data flow |
| `docs/coding-standards.md` | Comprehensive coding rules (23 sections) |
| `docs/deployment.md` | Step-by-step DAB deployment and CI/CD |
| `docs/create-tests-standards.md` | Testing standards and test file template |
| `docs/tests-refactoring.md` | Patterns for local + Databricks test compatibility |
| `AGENTS.md` | Shared agent instructions (Codex / other AI tools) |
