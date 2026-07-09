from dataclasses import dataclass
from pathlib import Path
import os
import yaml


@dataclass(frozen=True)
class RuntimeConfig:
    environment: str
    uc_catalog_name: str
    environment_name: str
    spark_quick_start_lib_path: str
    spark_quick_start_lib_name: str
    spark_quic_start_lib_catalog: str

def _try_get_widget(name: str) -> str | None:
    try:
        value = dbutils.widgets.get(name)  # noqa: F821
        return value if value else None
    except Exception:
        return None


def _try_get_spark_conf(name: str) -> str | None:
    try:
        value = spark.conf.get(name)  # noqa: F821
        return value if value else None
    except Exception:
        return None


def _load_yaml_config(environment: str) -> dict:
    possible_paths = [
        Path(f"./config/{environment}.yml"),
        Path(f"./config/{environment}.yaml"),
        Path(f"../config/{environment}.yml"),
        Path(f"../config/{environment}.yaml"),
        Path(f"../../config/{environment}.yml"),
        Path(f"../../config/{environment}.yaml"),
        Path(f"../../../config/{environment}.yml"),
        Path(f"../../../config/{environment}.yaml"),
        Path(f"/Workspace/Repos/config/{environment}.yml"),
        Path(f"/Workspace/Repos/config/{environment}.yaml"),
    ]

    for path in possible_paths:
        if path.exists():
            print(f"Loading config from {path}")
            with open(path, "r") as f:
                return yaml.safe_load(f) or {}

    return {}

def _get_value(
    name: str,
    yaml_config: dict,
    env_var_name: str | None = None,
    spark_conf_name: str | None = None,
    default: str | None = None,
) -> str | None:
    return (
        _try_get_widget(name)
        or yaml_config.get(name)
        or (_try_get_spark_conf(spark_conf_name) if spark_conf_name else None)
        or os.environ.get(env_var_name or name.upper())
        or default
    )


def load_runtime_config(environment: str | None = None) -> RuntimeConfig:
    resolved_environment = (
        environment
        or _try_get_widget("environment")
        or os.environ.get("PROJECT_ENV")
        or _try_get_spark_conf("project.environment")
        or "dev"
    )

    yaml_config = _load_yaml_config(resolved_environment)

    return RuntimeConfig(
        environment=resolved_environment,
        uc_catalog_name=_get_value(
            "UC_CATALOG_NAME",
            yaml_config,
            env_var_name="UC_CATALOG_NAME",
            spark_conf_name="project.uc_catalog_name",
            default=f"wcf_{resolved_environment}",
        ),
        environment_name=_get_value(
            "ENVIRONMENT_NAME",
            yaml_config,
            env_var_name="ENVIRONMENT_NAME",
            spark_conf_name="project.environment_name",
        ),
        spark_quick_start_lib_path=_get_value(
            "SPARK_QUICK_START_LIB_PATH",
            yaml_config,
            env_var_name="SPARK_QUICK_START_LIB_PATH",
            spark_conf_name="project.spark_quick_start_lib_path",
        ),
        spark_quick_start_lib_name=_get_value(
            "SPARK_QUICK_START_LIB_NAME",
            yaml_config,
            env_var_name="SPARK_QUICK_START_LIB_NAME",
            spark_conf_name="project.spark_quick_start_lib_name",
        ),
        spark_quic_start_lib_catalog=_get_value(
            "SPARK_QUICK_START_LIB_CATALOG",
            yaml_config,
            env_var_name="SPARK_QUICK_START_LIB_CATALOG",
            spark_conf_name="project.spark_quic_start_lib_catalog",
        )
    )

load_runtime_config("dev")