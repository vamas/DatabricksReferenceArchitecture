# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "1"
# ///
# MAGIC %md
# MAGIC # NB_BI_BIControlConnector
# MAGIC Drop-in replacement for `NB_BI_BIControl_Wrapper` using Delta tables instead of Azure SQL.
# MAGIC
# MAGIC `%run` this notebook from `NB_BI_ExecuteApplication` (or any orchestration notebook)
# MAGIC to get a ready-to-use `connector` object in scope.
# MAGIC
# MAGIC ## Methods
# MAGIC | Method | Description |
# MAGIC |---|---|
# MAGIC | `connector.get_load_context(entity_name, application_name, correlation_id, job_name)` | Build and return the JSON load context string for one entity |
# MAGIC | `connector.get_load_groups(application_name, correlation_id, job_name)` | Return all execution groups for an application, each with per-entity payloads |
# MAGIC | `connector.write_watermark(node_id, watermark_value)` | Persist a new HWM to `state_EntityHierarchyWatermarks` after a successful load |
# MAGIC
# MAGIC ## Configuration
# MAGIC Set the **Catalog** widget to your Unity Catalog name. Defaults to the current session catalog.

# COMMAND ----------

# MAGIC %pip install pyyaml

# COMMAND ----------

import sys
import os
from pathlib import Path

current_path = Path.cwd()

repo_root = None
for candidate in [
    current_path,
    current_path.parent,
    current_path.parent.parent,
    current_path.parent.parent.parent,
]:
    if (candidate / "src" / "data_platform").exists():
        repo_root = candidate
        break

if repo_root is None:
    raise FileNotFoundError(
        f"Could not find repo root containing src/data_platform. Current path: {current_path}"
    )

src_path = repo_root / "src"

if str(src_path) not in sys.path:
    sys.path.insert(0, str(src_path))

print(f"✓ Found repo root: {repo_root}")

from data_platform.runtime_config import load_runtime_config

cfg = load_runtime_config()

core_lib_path = f"/Volumes/{cfg.spark_quic_start_lib_catalog}/{cfg.spark_quick_start_lib_path}/{cfg.spark_quick_start_lib_name}"
os.environ["CORE_LIB_PATH"] = core_lib_path

print(f"Environment: {cfg.environment}")
print(f"UC Catalog: {cfg.uc_catalog_name}")
print(f"Library: {cfg.spark_quick_start_lib_name}")
print(f"Core Library Path: {core_lib_path}")


# COMMAND ----------

CATALOG = cfg.uc_catalog_name

# COMMAND ----------

# MAGIC %md
# MAGIC ## Library

# COMMAND ----------

# MAGIC %md
# MAGIC ### Imports

# COMMAND ----------

from __future__ import annotations

import json
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameter Resolver
# MAGIC
# MAGIC Python equivalent of `[metadata].[fn_ResolveParameters]`.
# MAGIC
# MAGIC Walks the `meta_EntityHierarchy` tree upward from a target node, applying
# MAGIC inheritance rules to build the resolved parameter set for a given context section:
# MAGIC - Level 0 (the node itself) always applies.
# MAGIC - Ancestor parameters apply only when `InheritFromParent = true`.
# MAGIC - On a key conflict the lowest level (closest to the target node) wins.
# MAGIC - Walk stops after 10 levels up.

# COMMAND ----------

VALID_CONTEXT_SECTIONS = {
    "global_context",
    "staging_context",
    "scd_context",
    "runtime_context",
    "logging_context",
}

MAX_INHERITANCE_DEPTH = 10

MANDATORY_SCHEMA_FIELDS = [
    {
        "metadata": {},
        "name":     "scdRowKey",
        "nullable": False,
        "type":     "string",
    },
    {
        "metadata": {},
        "name":     "scdDeletedFlag",
        "nullable": False,
        "type":     "string",
    }
]


@dataclass(frozen=True)
class ResolvedParameter:
    key: str
    value: str | None
    type: str  # String | Integer | Boolean | DateTime | Decimal | JSON


def _is_true(flag) -> bool:
    """Coerce a BIT/boolean/int/str flag to bool."""
    if isinstance(flag, str):
        return flag.strip().lower() in ("1", "true", "t", "yes", "y")
    return bool(flag)


class ParameterResolver:
    """
    Resolves inherited parameters for a node + context section.

    Args:
        hierarchy_rows: rows from meta_EntityHierarchy (NodeId, ParentNodeId).
        parameter_rows: rows from meta_Parameters (NodeId, ContextSection,
            ParameterKey, ParameterValue, ParameterType, InheritFromParent, Active).
    """

    def __init__(self, hierarchy_rows: Iterable[dict], parameter_rows: Iterable[dict]):
        self._parent: dict[int, int | None] = {}
        for r in hierarchy_rows:
            parent = r.get("ParentNodeId")
            self._parent[int(r["NodeId"])] = int(parent) if parent is not None else None

        self._params_by_node: dict[int, list[dict]] = {}
        for r in parameter_rows:
            self._params_by_node.setdefault(int(r["NodeId"]), []).append(r)

    def _ancestry(self, node_id: int) -> list[tuple[int, int]]:
        chain: list[tuple[int, int]] = []
        seen: set[int] = set()
        current: int | None = node_id
        level = 0
        while current is not None and current not in seen and level <= MAX_INHERITANCE_DEPTH:
            chain.append((current, level))
            seen.add(current)
            current = self._parent.get(current)
            level += 1
        return chain

    def resolve(self, node_id: int, context_section: str) -> list[ResolvedParameter]:
        if context_section not in VALID_CONTEXT_SECTIONS:
            raise ValueError(
                f"Invalid ContextSection {context_section!r}; "
                f"must be one of {sorted(VALID_CONTEXT_SECTIONS)}"
            )

        winners: dict[str, tuple[int, ResolvedParameter]] = {}

        for nid, level in self._ancestry(int(node_id)):
            for p in self._params_by_node.get(nid, ()):
                if p.get("ContextSection") != context_section:
                    continue
                if not _is_true(p.get("Active")):
                    continue
                if level > 0 and not _is_true(p.get("InheritFromParent")):
                    continue
                key = p["ParameterKey"]
                existing = winners.get(key)
                if existing is None or level < existing[0]:
                    winners[key] = (
                        level,
                        ResolvedParameter(
                            key=key,
                            value=p.get("ParameterValue"),
                            type=p.get("ParameterType", "String"),
                        ),
                    )

        return [rp for _, rp in winners.values()]

    def resolve_as_dict(self, node_id: int, context_section: str) -> dict[str, ResolvedParameter]:
        return {rp.key: rp for rp in self.resolve(node_id, context_section)}

# COMMAND ----------

import json
from typing import Optional, Dict, Any, List


class DynamicSourceQueryContextGenerator:
    """
    Generate dynamic query specification JSON for data ingestion from Unity Catalog tables.
    Replicates T-SQL stored procedure metadata.usp_DynamicSourceQueryContext.
    """
    
    def __init__(self, spark, catalog_name: str = "your_catalog"):
        """
        Initialize the generator.
        
        Args:
            spark: SparkSession instance
            catalog_name: Unity Catalog name (default: "your_catalog")
        """
        self.spark = spark
        self.catalog_name = catalog_name
    
    def get_unity_catalog_path(self, table_name: str) -> str:
        """
        Convert schema.table format to Unity Catalog path.
        
        Args:
            table_name: Table name in format 'schema.table'
            
        Returns:
            Full Unity Catalog path: 'catalog.schema.table'
        """
        return f"{self.catalog_name}.{table_name}"
    
    def generate(
        self,
        ingestion_table_mapping_id: int,
        num_partitions: int = 4,
        output_business_key_column_name: str = 'scdRowKey',
        output_deleted_flag_column_name: str = 'scdDeletedFlag',
        output_lakehouse_schema: str = 'Bronze',
        output_lakehouse_table_name: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Generate query specification JSON for a table mapping.
        
        Args:
            ingestion_table_mapping_id: ID from metadata.IngestionTableMapping table
            num_partitions: Number of partitions (default 4)
            output_business_key_column_name: Business key column name (default 'scdRowKey')
            output_deleted_flag_column_name: Deleted flag column name (default 'scdDeletedFlag')
            output_lakehouse_schema: Target schema (default 'Bronze')
            output_lakehouse_table_name: Optional table name override
            
        Returns:
            Dictionary with query specification JSON
            
        Raises:
            ValueError: If table mapping doesn't exist or has no business keys
        """
        # Get table mapping information
        table_info = self._get_table_mapping(ingestion_table_mapping_id)
        
        # Validate business keys exist
        self._validate_business_keys(ingestion_table_mapping_id, table_info['table_name'])
        
        # Build query components
        columns_list = self._get_columns_list(ingestion_table_mapping_id)
        source_deleted_flag = self._get_deleted_flag_column(ingestion_table_mapping_id)
        exclude_cdc_columns = self._get_exclude_cdc_columns(ingestion_table_mapping_id)
        
        # Build transform and select expressions
        transform_expressions = self._build_transform_expressions(
            ingestion_table_mapping_id,
            table_info['source_system'],
            output_business_key_column_name,
            source_deleted_flag
        )
        
        select_expressions = self._build_select_expressions(
            columns_list,
            output_business_key_column_name,
            output_deleted_flag_column_name
        )
        
        # Build final query spec
        table_identifier = self.get_unity_catalog_path(
            f"{table_info['target_schema']}.{table_info['table_name']}"
        )
        
        query_spec = {
            "excludeColumnsFromCDC": exclude_cdc_columns,
            "tables": [{
                "alias": "t1",
                "identifier": table_identifier,
                "kind": "table",
                "columns": columns_list
            }],
            "transform": transform_expressions,
            "select": select_expressions
        }
        
        return query_spec
    
    def _get_table_mapping(self, mapping_id: int) -> Dict[str, str]:
        """Get table mapping information."""
        df = self.spark.sql(f"""
            SELECT 
                TargetTableName,
                TargetSchema,
                SourceSystem
            FROM {CATALOG}.control.meta_ingestiontablemapping
            WHERE IngestionTableMappingId = {mapping_id}
        """)
        
        if df.count() == 0:
            raise ValueError(
                f"Ingestion table mapping with IngestionTableMappingId={mapping_id} doesn't exist"
            )
        
        row = df.first()
        return {
            'table_name': row.TargetTableName,
            'target_schema': row.TargetSchema,
            'source_system': row.SourceSystem
        }
    
    def _validate_business_keys(self, mapping_id: int, table_name: str):
        """Validate that business key columns exist."""
        count = self.spark.sql(f"""
            SELECT COUNT(*) as cnt
            FROM {CATALOG}.control.meta_ingestioncolumnmapping c
            JOIN {CATALOG}.control.meta_ingestiontablemapping t
                ON c.IngestionTableMappingId = t.IngestionTableMappingId
            WHERE t.IngestionTableMappingId = {mapping_id}
              AND c.IsActive = true
              AND c.IsBusinessKey = true
        """).first().cnt
        
        if count == 0:
            raise ValueError(f"Ingestion table mapping {table_name} has no Key Columns defined")
    
    def _get_columns_list(self, mapping_id: int) -> List[str]:
        """Get ordered list of column names."""
        df = self.spark.sql(f"""
            SELECT c.TargetColumnName
            FROM {CATALOG}.control.meta_ingestioncolumnmapping c
            JOIN {CATALOG}.control.meta_ingestiontablemapping t
                ON c.IngestionTableMappingId = t.IngestionTableMappingId
            WHERE t.IngestionTableMappingId = {mapping_id}
              AND c.IsActive = true
            ORDER BY c.ColumnOrder
        """)
        return [row.TargetColumnName for row in df.collect()]
    
    def _get_deleted_flag_column(self, mapping_id: int) -> Optional[str]:
        """Get source deleted flag column name if exists."""
        df = self.spark.sql(f"""
            SELECT c.TargetColumnName
            FROM {CATALOG}.control.meta_ingestioncolumnmapping c
            JOIN {CATALOG}.control.meta_ingestiontablemapping t
                ON c.IngestionTableMappingId = t.IngestionTableMappingId
            WHERE t.IngestionTableMappingId = {mapping_id}
              AND c.IsActive = true
              AND c.IsDeleteIndicator = true
            ORDER BY c.ColumnOrder
            LIMIT 1
        """)
        return df.first().TargetColumnName if df.count() > 0 else None
    
    def _get_exclude_cdc_columns(self, mapping_id: int) -> List[str]:
        """Get columns excluded from change detection."""
        df = self.spark.sql(f"""
            SELECT c.TargetColumnName
            FROM {CATALOG}.control.meta_ingestioncolumnmapping c
            JOIN {CATALOG}.control.meta_ingestiontablemapping t
                ON c.IngestionTableMappingId = t.IngestionTableMappingId
            WHERE t.IngestionTableMappingId = {mapping_id}
              AND c.IsActive = true
              AND c.IsChangeDetection = true
            ORDER BY c.ColumnOrder
        """)
        return [row.TargetColumnName for row in df.collect()]
    
    def _get_business_key_columns(self, mapping_id: int) -> List[str]:
        """Get ordered list of business key column names."""
        df = self.spark.sql(f"""
            SELECT c.TargetColumnName
            FROM {CATALOG}.control.meta_ingestioncolumnmapping c
            JOIN {CATALOG}.control.meta_ingestiontablemapping t
                ON c.IngestionTableMappingId = t.IngestionTableMappingId
            WHERE t.IngestionTableMappingId = {mapping_id}
              AND c.IsActive = true
              AND t.IsActive = true
              AND c.IsBusinessKey = true
            ORDER BY c.ColumnOrder
        """)
        return [row.TargetColumnName for row in df.collect()]
    
    def _build_type_conversion_expr(self, col_name: str, spark_type: str) -> Optional[Dict]:
        """Build type conversion expression for a column."""
        type_mapping = {
            'TIMESTAMP': {"fn": "to_timestamp", "args": [{"col": f"t1.{col_name}"}]},
            'DATE': {"fn": "to_date", "args": [{"col": f"t1.{col_name}"}]},
            'CHAR': {"fn": "cast", "args": [{"col": f"t1.{col_name}"}, {"lit": "string"}]},
            'STRING': {"fn": "cast", "args": [{"col": f"t1.{col_name}"}, {"lit": "string"}]},
            'varchar(max)': {"fn": "cast", "args": [{"col": f"t1.{col_name}"}, {"lit": "string"}]},
            'BIGINT': {"fn": "cast", "args": [{"col": f"t1.{col_name}"}, {"lit": "integer"}]},
            'INT': {"fn": "cast", "args": [{"col": f"t1.{col_name}"}, {"lit": "integer"}]},
            'DECIMAL': {"fn": "cast", "args": [{"col": f"t1.{col_name}"}, {"lit": "decimal"}]},
            'varbinary(max)': {"fn": "cast", "args": [{"col": f"t1.{col_name}"}, {"lit": "binary"}]}
        }
        return type_mapping.get(spark_type)
    
    def _build_transform_expressions(
        self,
        mapping_id: int,
        source_system: str,
        business_key_col_name: str,
        source_deleted_flag: Optional[str]
    ) -> List[Dict]:
        """Build transform expressions for type conversions and business key."""
        transform_list = []
        
        # Get column type mappings
        df = self.spark.sql(f"""
            SELECT 
                ROW_NUMBER() OVER (ORDER BY c.ColumnOrder, c.TargetColumnName) AS Sequence,
                c.TargetColumnName,
                c.SparkType
            FROM {CATALOG}.control.meta_ingestioncolumnmapping c
            JOIN {CATALOG}.control.meta_ingestiontablemapping t
                ON c.IngestionTableMappingId = t.IngestionTableMappingId
            WHERE t.IngestionTableMappingId = {mapping_id}
              AND c.IsActive = true
              AND t.IsActive = true
            ORDER BY c.ColumnOrder
        """)
        
        # Type conversion transforms
        for row in df.collect():
            expr = self._build_type_conversion_expr(row.TargetColumnName, row.SparkType)
            if expr:
                transform_list.append({
                    "sequence": row.Sequence,
                    "expr": expr,
                    "as": row.TargetColumnName
                })
        
        # Business key transforms
        business_key_columns = self._get_business_key_columns(mapping_id)
        
        # Step 1: Cast business keys to string
        for idx, col_name in enumerate(business_key_columns, start=1):
            transform_list.append({
                "sequence": 10000 + idx,
                "expr": {"fn": "cast", "args": [{"col": f"t1.{col_name}"}, {"lit": "string"}]},
                "as": f"t1.{col_name}_KeyColumn_str"
            })
        
        # Step 2: Coalesce nulls in business keys
        for idx, col_name in enumerate(business_key_columns, start=1):
            transform_list.append({
                "sequence": 20000 + idx,
                "expr": {"fn": "coalesce", "args": [
                    {"col": f"t1.{col_name}_KeyColumn_str"},
                    {"lit": ""}
                ]},
                "as": f"t1.{col_name}_KeyColumn_str_notnull"
            })
        
        # Step 3: Concat business keys with source system
        concat_args = [{"lit": "~"}, {"lit": source_system}]
        for col_name in business_key_columns:
            concat_args.append({"col": f"t1.{col_name}_KeyColumn_str_notnull"})
        
        transform_list.append({
            "sequence": 30000,
            "expr": {"fn": "concat_ws", "args": concat_args},
            "as": business_key_col_name
        })
        
        # Step 4: Add deleted indicator if no source column
        if source_deleted_flag is None:
            transform_list.append({
                "sequence": 40000,
                "expr": {"lit": "N"},
                "as": "RecordDeletedInSourceIndicator"
            })
        
        # Sort and remove sequence
        transform_list.sort(key=lambda x: x["sequence"])
        return [{"expr": t["expr"], "as": t["as"]} for t in transform_list]
    
    def _build_select_expressions(
        self,
        columns_list: List[str],
        business_key_col_name: str,
        deleted_flag_col_name: str
    ) -> List[Dict]:
        """Build select expressions for final output."""
        select_list = []
        
        # Regular columns
        for idx, col_name in enumerate(columns_list, start=1):
            select_list.append({
                "sequence": idx,
                "expr": {"col": f"t1.{col_name}"},
                "as": col_name
            })
        
        # Deleted flag
        select_list.append({
            "sequence": 10000,
            "expr": {"col": "RecordDeletedInSourceIndicator"},
            "as": deleted_flag_col_name
        })
        
        # Business key
        select_list.append({
            "sequence": 10001,
            "expr": {"col": business_key_col_name},
            "as": business_key_col_name
        })
        
        # Sort and remove sequence
        select_list.sort(key=lambda x: x["sequence"])
        return [{"expr": s["expr"], "as": s["as"]} for s in select_list]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Load Context Helpers
# MAGIC
# MAGIC Python equivalents of the SQL helper functions:
# MAGIC
# MAGIC | Helper | SQL equivalent |
# MAGIC |---|---|
# MAGIC | `format_parameter_value` | `fn_FormatParameterValue` |
# MAGIC | `map_source_type_to_spark` | `fn_GetSparkSchemaJson` (type-mapping layer) |
# MAGIC | `build_spark_schema` | `fn_GetSparkSchemaJson` (assembly layer) |
# MAGIC | `get_volume_path` | `fn_GetUnityCatalogVolumePath` |
# MAGIC | `get_tables_path` | `fn_GetUnityCatalogTablesPath` |

# COMMAND ----------

def format_parameter_value(value: str | None, param_type: str) -> Any:
    """
    Convert a stored ParameterValue string to a Python-native value for json.dumps.
    Mirrors fn_FormatParameterValue coercion behaviour exactly.
    """
    if value is None:
        return None
    if param_type == "Integer":
        try:
            return int(value)
        except (ValueError, TypeError):
            return 0
    if param_type == "Decimal":
        try:
            return float(Decimal(str(value).strip()))
        except (InvalidOperation, ValueError, TypeError):
            return 0.0
    if param_type == "Boolean":
        return value.strip().lower() in ("true", "1", "yes", "y", "t")
    if param_type == "JSON":
        try:
            return json.loads(value)
        except (json.JSONDecodeError, TypeError, ValueError):
            return None
    return str(value)


# Ordered prefix → Spark type rules. Longer/more-specific prefixes precede
# shorter ones that share a leading substring (e.g. NVARCHAR before VARCHAR).
_SPARK_TYPE_RULES: list[tuple[str, str]] = [
    ("NVARCHAR", "string"), ("VARCHAR",  "string"), ("NCHAR",  "string"),
    ("CHAR",     "string"), ("NTEXT",    "string"), ("TEXT",   "string"),
    ("INTEGER",  "integer"),("SMALLINT", "short"),  ("TINYINT","byte"),
    ("BIGINT",   "long"),   ("INT",      "integer"),
    ("BIT",      "boolean"),
    ("FLOAT",    "float"),  ("REAL",     "double"),
    ("DATETIME2","timestamp"),("SMALLDATETIME","timestamp"),
    ("DATETIME", "timestamp"),("DATE",   "date"),
    ("VARBINARY","binary"), ("BINARY",   "binary"),
]

_DECIMAL_PREC_RE = re.compile(
    r"^(?:DECIMAL|NUMERIC)\s*\(\s*(\d+)\s*,\s*(\d+)\s*\)", re.IGNORECASE
)


def map_source_type_to_spark(source_data_type: str | None) -> str:
    """
    Map a SQL Server SourceDataType string to a Spark type string.
    DECIMAL(19,4) → "decimal(19,4)"; bare DECIMAL → "decimal(10,0)".
    """
    if not source_data_type:
        return "string"
    t = source_data_type.strip().upper()
    if t.startswith("DECIMAL") or t.startswith("NUMERIC"):
        m = _DECIMAL_PREC_RE.match(source_data_type.strip())
        if m:
            return f"decimal({m.group(1)},{m.group(2)})"
        return "decimal(10,0)"
    for prefix, spark_type in _SPARK_TYPE_RULES:
        if t.startswith(prefix):
            return spark_type
    return "string"

def build_spark_schema(column_mappings: list[dict], append_mandatory_fields: bool = True) -> dict:
    """
    Build a Spark StructType descriptor dict from meta_IngestionColumnMapping rows.
    Active rows only, sorted by ColumnOrder ascending.
    """
    active = sorted(
        (c for c in column_mappings if _coerce_bool(c.get("IsActive"))),
        key=lambda c: c["ColumnOrder"],
    )
    return {
        "fields": [
            {
                "metadata": {},
                "name":     c["TargetColumnName"],
                "nullable": _coerce_bool(c.get("IsNullable", True)),
                "type":     map_source_type_to_spark(c.get("SourceDataType")),
            }
            for c in active
        ] + MANDATORY_SCHEMA_FIELDS,
        "type": "struct",
    }


def get_volume_path(catalog: str | None, relative_path: str | None) -> str | None:
    """Build a /Volumes/<catalog>/<relative_path> URI. Mirrors fn_GetUnityCatalogVolumePath."""
    if not catalog or not catalog.strip():
        return None
    cat = catalog.strip()
    rel = (relative_path or "").strip()
    return f"/Volumes/{cat}/{rel}" if rel else f"/Volumes/{cat}"


def get_tables_path(catalog: str | None, relative_path: str | None) -> str | None:
    """Build a <catalog>.<relative_path> UC identifier. Mirrors fn_GetUnityCatalogTablesPath."""
    if not catalog or not catalog.strip():
        return None
    cat = catalog.strip()
    rel = (relative_path or "").strip()
    return f"{cat}.{rel}" if rel else cat


def _coerce_bool(flag: Any) -> bool:
    if isinstance(flag, str):
        return flag.strip().lower() in ("1", "true", "t", "yes", "y")
    return bool(flag)


def _is_active(row: dict) -> bool:
    return _coerce_bool(row.get("Active", False))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Load Context Builder
# MAGIC
# MAGIC Python equivalent of `[metadata].[usp_GenerateLoadContext]`.
# MAGIC
# MAGIC Assembles the six-section load context dict for one LoadEntity.
# MAGIC Pure Python — no Spark dependency. `MetadataConnector` wraps this with
# MAGIC the Delta read layer.
# MAGIC
# MAGIC #### Known structural deltas from the SQL proc
# MAGIC | Section | Delta |
# MAGIC |---|---|
# MAGIC | `staging_context` | `{}` when no phases (proc emitted `{"stages": []}`) |
# MAGIC | `decimal` precision | `DECIMAL(19,4)` → `"decimal(19,4)"` (proc emitted bare `"decimal"`) |
# MAGIC | `dqf_context` | `{}` stub — pending open questions (see remaining_work.md) |

# COMMAND ----------

class LoadContextBuilder:
    """
    Assembles the full load context dict for one LoadEntity.

    Parameters
    ----------
    catalog : str
        Unity Catalog name used for path resolution.
    resolver : ParameterResolver
        Pre-constructed resolver instance.
    hierarchy_rows : list[dict]
        All rows from meta_EntityHierarchy.
    column_mapping_rows : list[dict]
        All rows from meta_IngestionColumnMapping.
    watermark_rows : list[dict]
        All rows from state_EntityHierarchyWatermarks.
    """

    def __init__(
        self,
        catalog: str,
        resolver: ParameterResolver,
        hierarchy_rows: list[dict],
        column_mapping_rows: list[dict],
        watermark_rows: list[dict],
        dqf_connector: DynamicSourceQueryContextGenerator
    ) -> None:
        self._catalog = catalog
        self._resolver = resolver

        self._hierarchy: dict[int, dict] = {
            int(r["NodeId"]): r for r in hierarchy_rows
        }
        self._col_mappings: dict[int, list[dict]] = {}
        for r in column_mapping_rows:
            mid = int(r["IngestionTableMappingId"])
            self._col_mappings.setdefault(mid, []).append(r)

        self._watermarks: dict[int, str] = {
            int(r["NodeId"]): r["WatermarkValue"] for r in watermark_rows
        }

        self._dqf_connector = dqf_connector

    def build(
        self,
        entity_name: str,
        application_name: str,
        correlation_id: str,
        pipeline_name: str,
    ) -> dict:
        """
        Build and return the load context dict for one entity.

        Returns a 6-key dict: global_context, staging_context, scd_context,
        runtime_context, logging_context, dqf_context.

        Raises ValueError if the entity is not found.
        """
        node = self._find_entity_node(entity_name, application_name)
        if node is None:
            raise ValueError(
                f"No active LoadEntity '{entity_name}' found under "
                f"active Application '{application_name}'."
            )

        node_id    = int(node["NodeId"])
        raw_mid    = node.get("IngestionTableMappingId")
        mapping_id = int(raw_mid) if raw_mid is not None else None

        return {
            "global_context":  self._build_global_context(node_id, entity_name, node, mapping_id),
            "staging_context": self._build_staging_context(node_id),
            "scd_context":     self._build_section(node_id, "scd_context"),
            "runtime_context": self._build_runtime_context(node_id, correlation_id, pipeline_name),
            "logging_context": self._build_logging_context(node_id, entity_name, application_name),
            # "dqf_context":     self._build_dqf_stub(node_id, mapping_id),
            "dqf_context":     self._build_dqf(node_id, mapping_id)
        }

    # ------------------------------------------------------------------
    # Entity lookup
    # ------------------------------------------------------------------

    def _find_entity_node(self, entity_name: str, application_name: str) -> dict | None:
        app_ids = {
            nid for nid, r in self._hierarchy.items()
            if r.get("NodeName") == application_name
            and r.get("NodeType") == "Application"
            and _is_active(r)
        }
        for r in self._hierarchy.values():
            parent_id = r.get("ParentNodeId")
            if (
                r.get("NodeName") == entity_name
                and r.get("NodeType") == "LoadEntity"
                and _is_active(r)
                and parent_id is not None
                and int(parent_id) in app_ids
            ):
                return r
        return None

    # ------------------------------------------------------------------
    # Section builders
    # ------------------------------------------------------------------

    def _build_section(self, node_id: int, context_section: str) -> dict:
        resolved = self._resolver.resolve_as_dict(node_id, context_section)
        return {
            key: format_parameter_value(rp.value, rp.type)
            for key, rp in resolved.items()
        }

    def _build_global_context(
        self, node_id: int, entity_name: str, node: dict, mapping_id: int | None
    ) -> dict:
        ctx = self._build_section(node_id, "global_context")
        ctx["hwm"]         = self._watermarks.get(node_id, "1900-01-01 00:00:00.000000")
        ctx["entity_name"] = entity_name

        schema = self._resolve_staging_schema(node, mapping_id)
        if schema is not None:
            ctx["staging_table_schema"] = schema

        ctx["staging_table_path"] = get_tables_path(self._catalog, node.get("StagingRelativePath"))
        ctx["target_table_path"]  = get_tables_path(self._catalog, node.get("TargetRelativePath"))
        return ctx

    def _resolve_staging_schema(self, node: dict, mapping_id: int | None) -> dict | None:
        if mapping_id is not None:
            cols = self._col_mappings.get(mapping_id, [])
            return build_spark_schema(cols, True) if cols else None
        raw = node.get("StagingSchema")
        if raw:
            try:
                parsed = json.loads(raw)
                if isinstance(parsed, dict):
                    return parsed
            except (json.JSONDecodeError, TypeError):
                pass
        return None

    def _build_staging_context(self, node_id: int) -> dict:
        """
        No phases → {} (structural delta: SQL proc emitted {"stages": []}).
        With phases → {"stages": [...]} — UNCONFIRMED against a second target
        example; validate before relying on multi-phase behaviour.
        """
        phases = sorted(
            [
                r for r in self._hierarchy.values()
                if r.get("ParentNodeId") is not None
                and int(r["ParentNodeId"]) == node_id
                and r.get("NodeType") == "StagingPhase"
                and _is_active(r)
            ],
            key=lambda r: r["ExecutionGroup"] if r.get("ExecutionGroup") is not None else 2**31,
        )
        if not phases:
            return {"stages": []}

        stages: list[dict] = []
        for phase in phases:
            phase_nid = int(phase["NodeId"])
            stage: dict[str, Any] = {"nb_name": phase.get("NotebookName") or ""}
            phase_params = self._build_section(phase_nid, "staging_context")
            if phase_params:
                stage["staging_context"] = phase_params
            stages.append(stage)
        return {"stages": stages}

    def _build_runtime_context(self, node_id: int, correlation_id: str, pipeline_name: str) -> dict:
        ctx = self._build_section(node_id, "runtime_context")
        ctx["correlation_id"] = correlation_id
        ctx["pipeline_name"]  = pipeline_name
        return ctx

    def _build_logging_context(self, node_id: int, entity_name: str, application_name: str) -> dict:
        ctx = self._build_section(node_id, "logging_context")
        if not ctx.get("log_file_name"):
            ctx["log_file_name"] = f"{application_name}_{entity_name}"
        raw_dir    = ctx.get("log_file_dir")
        raw_dir_str = raw_dir if isinstance(raw_dir, str) else ""
        date_stamp  = datetime.now(timezone.utc).strftime("%Y%m%d")
        combined    = f"{raw_dir_str}/{date_stamp}" if raw_dir_str else date_stamp
        ctx["log_file_dir"] = get_volume_path(self._catalog, combined)
        return ctx
    
    def _build_dqf(self, node_id: int, mapping_id: int | None) -> dict:
        """
        DQF context stub — returns {} until open questions are resolved.
        See remaining_work.md §4 for implementation notes.
        """
        return self._dqf_connector.generate(
            ingestion_table_mapping_id=mapping_id,
            output_business_key_column_name='scdRowKey',
            output_deleted_flag_column_name='scdDeletedFlag',
            output_lakehouse_schema='Bronze'
    )

    def _build_dqf_stub(self, node_id: int, mapping_id: int | None) -> dict:
        """
        DQF context stub — returns {} until open questions are resolved.
        See remaining_work.md §4 for implementation notes.
        """
        return {}
    
    # class DynamicSourceQueryContextGenerator:
    # """
    # Generate dynamic query specification JSON for data ingestion from Unity Catalog tables.
    # Replicates T-SQL stored procedure metadata.usp_DynamicSourceQueryContext.
    # """
    
    # def __init__(self, spark, catalog_name: str = "your_catalog"):

# COMMAND ----------

# MAGIC %md
# MAGIC ### Metadata Connector
# MAGIC
# MAGIC Delta-backed drop-in replacement for `AzureSqlConnector`.
# MAGIC
# MAGIC Reads all metadata tables once on first use (lazy load, cached for the
# MAGIC lifetime of the notebook session). Re-run the **Connect** cell below to
# MAGIC force a fresh read — useful after inserting or updating metadata rows.

# COMMAND ----------

class MetadataConnector:
    """
    Delta-backed connector that serves load-context payloads to orchestration notebooks.

    Parameters
    ----------
    spark :
        Active SparkSession.
    catalog : str
        Unity Catalog name (e.g. "dbx_dataeng_prod_ca_central_01").
    metadata_schema : str
        Schema containing the meta_* tables. Default: "metadata".
    state_schema : str
        Schema containing state_EntityHierarchyWatermarks. Default: "metadata".
    max_parallel_entities : int
        Injected into every group dict. Default: 4.
    fail_group_on_error : bool
        Whether a single entity failure aborts the whole group. Default: True.
    """

    def __init__(
        self,
        spark: Any,
        catalog: str,
        metadata_schema: str = "control",
        state_schema: str = "control",
        max_parallel_entities: int = 4,
        fail_group_on_error: bool = True,
    ) -> None:
        self._spark                 = spark
        self._catalog               = catalog
        self._metadata_schema       = metadata_schema
        self._state_schema          = state_schema
        self._max_parallel_entities = max_parallel_entities
        self._fail_group_on_error   = fail_group_on_error
        self._builder: LoadContextBuilder | None = None
        self._hierarchy_rows: list[dict] | None  = None
        self._dqf_connector         = DynamicSourceQueryContextGenerator(spark=spark, catalog_name=catalog)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get_load_context(
        self,
        entity_name: str,
        application_name: str,
        correlation_id: str,
        job_name: str,
    ) -> str:
        """
        Build and return the JSON-serialised load context for one entity.

        Parameters
        ----------
        entity_name : str
            NodeName of the LoadEntity (e.g. "TransactionHistory").
        application_name : str
            NodeName of the parent Application (e.g. "Bronze").
        correlation_id : str
            Pipeline run identifier; always overwrites any stored value.
        job_name : str
            Job / pipeline name; mapped to pipeline_name in the context.

        Returns
        -------
        str
            JSON string containing the six-section load context.
        """
        self._ensure_loaded()
        ctx = self._builder.build(
            entity_name=entity_name,
            application_name=application_name,
            correlation_id=correlation_id,
            pipeline_name=job_name,
        )
        return json.dumps(ctx)

    def get_load_groups(
        self,
        application_name: str,
        correlation_id: str,
        job_name: str,
    ) -> list[dict]:
        """
        Return all execution groups for an Application with per-entity payloads.

        Returns
        -------
        list[dict]
            [{"group": N, "max_parallel_entities": N, "fail_group_on_error": bool,
              "entities": [{"entity_name": str, "payload": str}]}]
        """
        self._ensure_loaded()

        app_node = next(
            (
                r for r in self._hierarchy_rows
                if r.get("NodeType") == "Application"
                and r.get("NodeName") == application_name
                and _is_active(r)
            ),
            None,
        )
        if app_node is None:
            raise ValueError(
                f"No active Application node named '{application_name}' found in "
                f"{self._catalog}.{self._metadata_schema}.meta_EntityHierarchy."
            )

        app_node_id = int(app_node["NodeId"])
        child_entities = [
            r for r in self._hierarchy_rows
            if r.get("NodeType") == "LoadEntity"
            and r.get("ParentNodeId") is not None
            and int(r["ParentNodeId"]) == app_node_id
            and _is_active(r)
        ]

        groups: dict[int, list[dict]] = defaultdict(list)
        for entity in child_entities:
            eg        = entity.get("ExecutionGroup")
            group_key = int(eg) if eg is not None else 0
            groups[group_key].append(entity)

        result: list[dict] = []
        for group_num in sorted(groups.keys()):
            group_entities = sorted(groups[group_num], key=lambda r: str(r.get("NodeName", "")))
            entities_payloads = [
                {
                    "entity_name": row["NodeName"],
                    "payload": self.get_load_context(
                        entity_name=row["NodeName"],
                        application_name=application_name,
                        correlation_id=correlation_id,
                        job_name=job_name,
                    ),
                }
                for row in group_entities
            ]
            result.append({
                "group":                group_num,
                "max_parallel_entities": self._max_parallel_entities,
                "fail_group_on_error":   self._fail_group_on_error,
                "entities":              entities_payloads,
            })
        return result

    def write_watermark(self, node_id: int, watermark_value: str) -> None:
        """
        Upsert the high-water mark for one entity into state_EntityHierarchyWatermarks.
        Call this after a successful load with the hwm returned by the orchestrator.
        Invalidates the internal cache so the next call reads the fresh value.
        """
        tbl = f"{self._catalog}.{self._state_schema}.state_EntityHierarchyWatermarks"
        self._spark.sql(f"""
            MERGE INTO {tbl} AS t
            USING (SELECT {node_id} AS NodeId, '{watermark_value}' AS WatermarkValue) AS s
            ON t.NodeId = s.NodeId
            WHEN MATCHED THEN UPDATE SET
                t.WatermarkValue = s.WatermarkValue,
                t.ModifiedDate   = current_timestamp(),
                t.ModifiedBy     = current_user()
            WHEN NOT MATCHED THEN INSERT
                (NodeId, WatermarkValue, CreatedDate, ModifiedDate, CreatedBy, ModifiedBy)
            VALUES
                (s.NodeId, s.WatermarkValue,
                 current_timestamp(), current_timestamp(),
                 current_user(), current_user())
        """)
        # Invalidate cache so next call reads the fresh watermark.
        self._builder        = None
        self._hierarchy_rows = None

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _ensure_loaded(self) -> None:
        """Load all metadata tables from Delta on first call; no-op thereafter."""
        if self._builder is not None:
            return

        meta  = f"{self._catalog}.{self._metadata_schema}"
        state = f"{self._catalog}.{self._state_schema}"

        hierarchy_rows      = self._collect(f"{meta}.meta_EntityHierarchy",
            "NodeId", "ParentNodeId", "NodeType", "NodeName", "ApplicationName",
            "Active", "ExecutionGroup", "NotebookName", "IngestionTableMappingId",
            "StagingRelativePath", "TargetRelativePath", "StagingSchema")
        parameter_rows      = self._collect(f"{meta}.meta_Parameters",
            "NodeId", "ContextSection", "ParameterKey",
            "ParameterValue", "ParameterType", "InheritFromParent", "Active")
        column_mapping_rows = self._collect(f"{meta}.meta_IngestionColumnMapping",
            "IngestionTableMappingId", "TargetColumnName",
            "SourceDataType", "IsNullable", "ColumnOrder", "IsActive")
        watermark_rows      = self._collect(f"{state}.state_EntityHierarchyWatermarks",
            "NodeId", "WatermarkValue")

        resolver        = ParameterResolver(hierarchy_rows, parameter_rows)
        self._builder   = LoadContextBuilder(
            catalog             = self._catalog,
            resolver            = resolver,
            hierarchy_rows      = hierarchy_rows,
            column_mapping_rows = column_mapping_rows,
            watermark_rows      = watermark_rows,
            dqf_connector       = self._dqf_connector
        )
        self._hierarchy_rows = hierarchy_rows

    def _collect(self, full_table_name: str, *columns: str) -> list[dict]:
        df = self._spark.table(full_table_name)
        if columns:
            df = df.select(*columns)
        return [row.asDict() for row in df.collect()]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Connect

# COMMAND ----------

connector = MetadataConnector(spark=spark, catalog=CATALOG)
print(f"✓ MetadataConnector ready — catalog: {CATALOG}")
