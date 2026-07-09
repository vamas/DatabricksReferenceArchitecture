# Refactor Notebook Logic to Shared Library

Refactor duplicated or complex notebook logic into reusable Python code under `src/`.

Follow these rules:

- Keep notebook behavior unchanged.
- Extract pure functions where possible.
- Avoid direct `dbutils` usage in low-level functions.
- Add tests for extracted logic.
- Keep notebook entry point thin.
- Preserve structured result format.
- Preserve existing logging behavior unless improving it safely.

Output:

1. Summary of extracted logic.
2. Files changed.
3. Tests added or updated.
4. Compatibility notes.