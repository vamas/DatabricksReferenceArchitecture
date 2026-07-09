---
applyTo: "notebooks/**/*.py"
---

# Databricks Notebook Instructions

These files are Databricks source-format notebooks.

Keep notebooks thin and orchestration-focused.

Notebook entry points should follow this shape:

1. Bootstrap imports and repo path.
2. Read widgets or task parameters.
3. Resolve environment configuration.
4. Create or load execution context.
5. Call shared Python library code.
6. Capture metrics.
7. Return structured JSON.

Do not duplicate common helper functions across notebooks.

Do not use large JSON strings as widget defaults.

Do not hardcode catalog, schema, table, secret, or workspace path values.

Prefer shared functions from `src/`.

Use `dbutils.notebook.exit(json.dumps(result))` only for compact structured results.

For long or complex context, pass an identifier and retrieve details from BI_Control or a config file.