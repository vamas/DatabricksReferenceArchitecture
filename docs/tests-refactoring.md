# Tests Refactoring Guide (DBX + Local)

This document captures the refactoring patterns used to make tests run in both:

- local/CI pytest execution
- Databricks bundle/runtime execution (DBX, including serverless Spark Connect)

## 1. Move imports to current package namespace

Use `spark_quick_start` imports (current design), not legacy `fabric_quick_start` paths.

Example:

```python
from spark_quick_start.orchestration.transformers.candidate_guard import CandidateGuardTransformer
```

## 2. Make tests self-bootstrap `src/` imports

Do not depend on editable installs in DBX. Add this near the top of each test module:

```python
from pathlib import Path
import sys

repo_root = Path(__file__).resolve().parents[1]
src_path = repo_root / "src"
if str(src_path) not in sys.path:
	sys.path.insert(0, str(src_path))
```

Why: DBX collection can happen before runtime path setup, so per-file bootstrap is safest.

## 3. Avoid `conftest.py` in workspace-backed DBX paths

In DBX, filesystem restrictions can cause:

`OSError: [Errno 95] Operation not supported: .../__pycache__`

Practical pattern in this repo:

- prefer per-test-file `src/` bootstrap (section 2)
- avoid relying on `tests/conftest.py` for critical path setup

## 4. Spark fixture must support Spark Connect

Do not force `.master("local[1]")` when running on DBX serverless.

Use active session first:

```python
@pytest.fixture(scope="session")
def spark():
	active = SparkSession.getActiveSession()
	if active is not None:
		return active
	return (
		SparkSession.builder
		.master("local[1]")
		.appName("test_name")
		.config("spark.sql.shuffle.partitions", "1")
		.getOrCreate()
	)
```

## 5. Mark runtime context as serverless in tests where needed

Some transformers branch behavior using `runtime_ctx.serverless`.
For DBX serverless compatibility, set:

```python
RuntimeContext({
	"correlation_id": "c",
	"pipeline_name": "p",
	"application_name": "a",
	"serverless": True,
})
```

Why: avoids unsupported operations such as DataFrame cache/persist in serverless paths.

## 6. Notebook test entrypoint hardening

For notebook-driven pytest execution in DBX, use all of:

- auto repo-root discovery
- disable bytecode writes:
  - `os.environ["PYTHONDONTWRITEBYTECODE"] = "1"`
  - `sys.dont_write_bytecode = True`
- disable pytest cache provider:
  - `-p no:cacheprovider`

Example pytest invocation:

```python
pytest.main(["tests", "-v", "--tb=short", "-p", "no:cacheprovider"])
```

## 7. Keep test discovery explicit

Use `pytest.ini` in repo root:

```ini
[pytest]
testpaths = tests
python_files = test_*.py
python_classes = Test*
python_functions = test_*
```

## 8. Compatibility shims for renamed modules

When older code imports historical module names, keep lightweight shims under `src/spark_quick_start/` to preserve runtime compatibility.

Current example in this repo:

- `spark_logging.py` re-exporting from `orchestration_logging.py`

## 9. Refactoring checklist

For each migrated test file:

1. Replace legacy import namespace.
2. Add local `src/` path bootstrap.
3. Make Spark fixture Spark Connect-safe.
4. Set serverless runtime flags when logic depends on it.
5. Run local pytest for file.
6. Run DBX notebook entrypoint.

