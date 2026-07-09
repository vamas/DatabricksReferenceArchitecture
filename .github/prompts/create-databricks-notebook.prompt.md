# Create Databricks Notebook

Create or update a Databricks source-format notebook.

Follow these rules:

- Keep the notebook thin.
- Use shared Python functions from `src/`.
- Read only required widgets or task parameters.
- Avoid large widget defaults.
- Resolve environment-specific values from config, bundle variables, or BI_Control.
- Return a compact structured JSON result.
- Include logging, metrics, and error handling.

The notebook should follow this flow:

1. Bootstrap.
2. Input parsing.
3. Context resolution.
4. Validation.
5. Execution.
6. Metrics.
7. Structured exit result.

Before writing code, inspect related notebooks for existing conventions.