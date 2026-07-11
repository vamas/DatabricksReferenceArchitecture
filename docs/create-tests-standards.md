# Create Tests Standards

This standard defines how to create new tests for this repository so they work consistently in local, CI, and Databricks (DBX).

## Scope

Applies to all files under `tests/` and notebook-driven test execution in `notebooks/tests/`.

## Core principles

- Use `pytest`.
- Prefer small, deterministic unit tests.
- Keep Spark input data tiny and explicit.
- Avoid requiring live Databricks dependencies for ordinary unit tests.
- Use current package namespace (`spark_quick_start`).

## File naming and placement

- Path: `tests/`
- File pattern: `test_*.py`
- Function pattern: `test_*`

Discovery is controlled by `pytest.ini`.

## Import and path standard

Each test file that imports project code should bootstrap `src/`:

```python
from pathlib import Path
import sys

repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))
```

Then import from `spark_quick_start`.

## Spark fixture standard

Use an active Spark session when available (DBX/Spark Connect), otherwise create local fallback:

```python
import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    active = SparkSession.getActiveSession()
    if active is not None:
        return active

    return (
        SparkSession.builder
        .master("local[1]")
        .appName("test_suite")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
```

## Runtime context standard for serverless-sensitive logic

If tested logic branches on `runtime_ctx.serverless` or uses operations unsupported in serverless (for example cache/persist), set:

```python
RuntimeContext({
    "correlation_id": "c",
    "pipeline_name": "p",
    "application_name": "a",
    "serverless": True,
})
```

## Assertions standard

- Assert behavior, not implementation details.
- For exception tests:
  - assert exception type
  - assert key message fragment
- For DataFrame tests:
  - validate expected row count and key fields
  - avoid broad string-matching on full plans/errors unless necessary

## DBX notebook runner standard

For notebook-based test execution:

- auto-discover repo root
- set:
  - `os.environ["PYTHONDONTWRITEBYTECODE"] = "1"`
  - `sys.dont_write_bytecode = True`
- run pytest with:
  - `-p no:cacheprovider`

Reason: workspace-backed filesystem may not support `__pycache__` or pytest cache writes.

## Legacy compatibility

If old imports still exist in external callers, maintain thin compatibility shims in `src/spark_quick_start/` rather than duplicating logic.

## New test file template

```python
from __future__ import annotations

from pathlib import Path
import sys

import pytest
from pyspark.sql import SparkSession

repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))


@pytest.fixture(scope="session")
def spark():
    active = SparkSession.getActiveSession()
    if active is not None:
        return active

    return (
        SparkSession.builder
        .master("local[1]")
        .appName("test_suite")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )


def test_example():
    assert True
```

## Minimum validation before commit

1. Run targeted tests for changed files.
2. Run full collection:
   - `pytest --collect-only -q`
3. If changes affect notebook test runner, execute notebook test entrypoint once in DBX.
