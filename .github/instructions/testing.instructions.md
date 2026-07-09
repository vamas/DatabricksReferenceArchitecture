---
applyTo: "tests/**/*.py"
---

# Testing Instructions

Use pytest.

Prefer pure unit tests where possible.

Do not require a live Databricks workspace for ordinary unit tests.

Mock Databricks-specific dependencies.

Mock `dbutils`, secrets, widgets, task values, and external connections.

For Spark tests, keep input data small and explicit.

Test edge cases:

- missing metadata
- empty entity list
- failed notebook execution
- partial group failure
- invalid configuration
- missing watermark
- schema mismatch