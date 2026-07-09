---
applyTo: "src/**/*.py"
---

# Python Library Instructions

Shared data engineering logic belongs here.

Use clear module boundaries:

- configuration
- orchestration
- logging
- metadata access
- Spark transformations
- Delta merge operations
- validation
- utilities

Prefer typed function signatures.

Avoid notebook-only dependencies in reusable library code.

Do not call `dbutils` directly from low-level library functions unless wrapped behind an adapter.

Separate pure logic from Spark I/O where practical.

Add pytest tests for pure logic.

Keep Spark-specific code isolated and injectable where possible.