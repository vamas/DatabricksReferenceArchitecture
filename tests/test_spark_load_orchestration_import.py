from __future__ import annotations

from importlib import import_module
from pathlib import Path
import sys


def test_import_spark_load_orchestration_module() -> None:
    """Ensure the compatibility shim imports from local src in test context."""
    repo_root = Path(__file__).resolve().parents[1]
    src_path = repo_root / "src"

    if str(src_path) not in sys.path:
        sys.path.insert(0, str(src_path))

    module = import_module("spark_quick_start.spark_load_orchestration")

    assert hasattr(module, "create_staging_main_function")
    assert callable(module.create_staging_main_function)
