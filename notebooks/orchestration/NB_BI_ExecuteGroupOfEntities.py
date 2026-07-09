# Databricks notebook source
import json
import time
import traceback
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

# COMMAND ----------

dbutils.widgets.text("fail_group_on_error",     "True",     "Fail group and stop execution")
dbutils.widgets.text("entity_group",            "[]",       "Array of entities in a group")
dbutils.widgets.text("max_parallel_entities",   "3",        "Maximum number of entities to process in parallel") 

fail_group_on_error         = bool(dbutils.widgets.get("fail_group_on_error"))
entity_group                = dbutils.widgets.get("entity_group")
max_parallel_entities       = int(dbutils.widgets.get("max_parallel_entities"))

if not entity_group:
    raise ValueError("Required parameter 'entity_group' was not provided.")

try:
    entities = json.loads(entity_group)
except Exception as ex:
    raise ValueError(f"Invalid entity_group. Expected valid JSON. Error: {str(ex)}")

# COMMAND ----------

# entities_str = '''[
#                     {
#                         "entity_name": "ProductInventory",
#                         "payload": {"global_context": {"source_system": "CS","hwm":"1900-01-01 00:00:00.000000","entity_name":"ProductInventory","staging_table_schema":{"fields":[{"metadata":{},"name":"ProductID","nullable":true,"type":"integer"},{"metadata":{},"name":"LocationID","nullable":true,"type":"short"},{"metadata":{},"name":"Shelf","nullable":true,"type":"string"},{"metadata":{},"name":"Bin","nullable":true,"type":"short"},{"metadata":{},"name":"Quantity","nullable":true,"type":"short"},{"metadata":{},"name":"rowguid","nullable":true,"type":"string"},{"metadata":{},"name":"ModifiedDate","nullable":true,"type":"timestamp"}],"type":"struct"},"staging_table_path":"dbx_dataeng_test_ca_central_01_7405617526458037.stage.ProductInventory","target_table_path":"dbx_dataeng_test_ca_central_01_7405617526458037.bronze.ProductInventory"}, "staging_context": {"stages": []}, "scd_context": {"business_key_column": "scdRowKey", "correlation_id_column": "scdCorrelationId", "current_flag_value": "Y", "default_max_timestamp": "2999-12-31 23:59:59.999999", "deleted_flag_column": "scdDeletedFlag", "deleted_flag_value": "Y", "effective_from_column": "scdEffectiveFrom", "effective_to_column": "scdEffectiveTo", "hash_column": "scdHash", "hash_separator": "~", "inactive_flag_value": "N", "load_type": "Incremental", "not_deleted_flag_value": "N", "scd_type": "scd2", "source_system_column": "scdSourceSystem", "version_column": "scdVersion"}, "runtime_context": {"application_name": "SilverLoad", "max_parallel_staging": 5, "num_partitions": 4,"correlation_id":"3242342","pipeline_name":"23423423"}, "logging_context": {"log_file_dir": "\\/Volumes\\/dbx_dataeng_test_ca_central_01_7405617526458037\\/raw\\/logs\\/20260610", "logging_level": "INFO","log_file_name":"Bronze_ProductInventory"}, "dqf_context": {"excludeColumnsFromCDC":["ProductID","LocationID","Shelf","Bin","Quantity","rowguid","ModifiedDate"],"tables":[{"alias":"t1","identifier":"dbx_dataeng_test_ca_central_01_7405617526458037.raw.ProductInventory","kind":"table","columns":["ProductID","LocationID","Shelf","Bin","Quantity","rowguid","ModifiedDate"]}],"transform":[{"Sequence":10000,"expr":{"fn":"cast","args":[{"col":"t1.Bin"},{"lit":"string"}]},"as":"t1.Bin_KeyColumn_str"},{"Sequence":10000,"expr":{"fn":"cast","args":[{"col":"t1.LocationID"},{"lit":"string"}]},"as":"t1.LocationID_KeyColumn_str"},{"Sequence":10000,"expr":{"fn":"cast","args":[{"col":"t1.ProductID"},{"lit":"string"}]},"as":"t1.ProductID_KeyColumn_str"},{"Sequence":10000,"expr":{"fn":"cast","args":[{"col":"t1.Shelf"},{"lit":"string"}]},"as":"t1.Shelf_KeyColumn_str"},{"Sequence":20000,"expr":{"fn":"coalesce","args":[{"col":"t1.Bin_KeyColumn_str"},{"lit":""}]},"as":"t1.Bin_KeyColumn_str_notnull"},{"Sequence":20000,"expr":{"fn":"coalesce","args":[{"col":"t1.LocationID_KeyColumn_str"},{"lit":""}]},"as":"t1.LocationID_KeyColumn_str_notnull"},{"Sequence":20000,"expr":{"fn":"coalesce","args":[{"col":"t1.ProductID_KeyColumn_str"},{"lit":""}]},"as":"t1.ProductID_KeyColumn_str_notnull"},{"Sequence":20000,"expr":{"fn":"coalesce","args":[{"col":"t1.Shelf_KeyColumn_str"},{"lit":""}]},"as":"t1.Shelf_KeyColumn_str_notnull"},{"Sequence":30000,"expr":{"fn":"concat_ws","args":[{"lit":"~"},{"lit":"AW2022"},{"col":"t1.ProductID_KeyColumn_str_notnull"},{"col":"t1.LocationID_KeyColumn_str_notnull"},{"col":"t1.Shelf_KeyColumn_str_notnull"},{"col":"t1.Bin_KeyColumn_str_notnull"}]},"as":"scdRowKey"},{"Sequence":40000,"expr":{ "lit": "N" },"as":"RecordDeletedInSourceIndicator"}],"select":[{"Sequence":1,"expr":{"col":"t1.ProductID"},"as":"ProductID"},{"Sequence":2,"expr":{"col":"t1.LocationID"},"as":"LocationID"},{"Sequence":3,"expr":{"col":"t1.Shelf"},"as":"Shelf"},{"Sequence":4,"expr":{"col":"t1.Bin"},"as":"Bin"},{"Sequence":5,"expr":{"col":"t1.Quantity"},"as":"Quantity"},{"Sequence":6,"expr":{"col":"t1.rowguid"},"as":"rowguid"},{"Sequence":7,"expr":{"col":"t1.ModifiedDate"},"as":"ModifiedDate"},{"Sequence":10000,"expr":{ "col": "RecordDeletedInSourceIndicator" },"as":"scdDeletedFlag"},{"Sequence":10001,"expr":{ "col": "scdRowKey" },"as":"scdRowKey"}]}}
#                     }
#                 ]'''
# fail_group_on_error = True
# max_parallel_entities = 2

# entities = json.loads(entities_str)

# COMMAND ----------

def utc_now_iso():
    return datetime.now(timezone.utc).isoformat()


def execute_entity(entity: dict) -> dict:
    """
    Executes one entity/table by calling NB_BI_Execute_Entity.
    Returns a structured result dictionary.
    """

    entity_name = entity.get("entity_name")

    started_at = utc_now_iso()
    start_time = time.time()

    if not entity_name:
        return {
            "entity_name": None,
            "status": "Failed",
            "started_at": started_at,
            "ended_at": utc_now_iso(),
            "duration_seconds": 0,
            "error_message": "Entity is missing required property 'entity_name'.",
            "notebook_result": None
        }

    entity_payload = json.loads(entity["payload"])

    try:
        print(f"[START] Entity: {entity_name}")

        # print(json.dumps(entity_payload))

        notebook_result_raw = dbutils.notebook.run(
            "NB_BI_LoadEntity",
            timeout_seconds=0,
            arguments={
                "load_context": json.dumps(entity_payload)
            }
        )

        duration_seconds = round(time.time() - start_time, 2)

        try:
            notebook_result = json.loads(notebook_result_raw)
        except Exception:
            notebook_result = {
                "raw_result": notebook_result_raw
            }

        print(f"[SUCCESS] Entity: {entity_name}, duration: {duration_seconds}s")

        return {
            "entity_name": entity_name,
            "status": "Succeeded",
            "started_at": started_at,
            "ended_at": utc_now_iso(),
            "duration_seconds": duration_seconds,
            "error_message": None,
            "notebook_result": notebook_result
        }

    except Exception as ex:
        duration_seconds = round(time.time() - start_time, 2)

        error_message = str(ex)
        error_trace = traceback.format_exc()

        print(f"[FAILED] Entity: {entity_name}, duration: {duration_seconds}s")
        print(error_message)

        return {
            "entity_name": entity_name,
            "status": "Failed",
            "started_at": started_at,
            "ended_at": utc_now_iso(),
            "duration_seconds": duration_seconds,
            "error_message": error_message,
            "error_trace": error_trace,
            "notebook_result": None
        }

# COMMAND ----------

group_started_at = utc_now_iso()
group_start_time = time.time()

results = []

effective_parallelism = min(max_parallel_entities, len(entities))

print(f"Executing {len(entities)} entities with parallelism = {effective_parallelism}")

with ThreadPoolExecutor(max_workers=effective_parallelism) as executor:
    future_to_entity = {
        executor.submit(execute_entity, entity): entity
        for entity in entities
    }

    for future in as_completed(future_to_entity):
        entity = future_to_entity[future]
        entity_name = entity.get("entity_name")

        try:
            nb_result = future.result()
            result = {
                "entity_name": entity_name,
                "has_error": nb_result["notebook_result"]["has_error"],
                "started_at": nb_result["notebook_result"]["metrics"]["start_time"],
                "ended_at": nb_result["notebook_result"]["metrics"]["end_time"],
                "duration_seconds": nb_result["notebook_result"]["metrics"]["duration_seconds"],
                "error_message": nb_result["notebook_result"]["error_details"]["error_message"] if nb_result["notebook_result"]["has_error"] else None,
                "error_trace": nb_result["notebook_result"]["error_details"]["traceback"] if nb_result["notebook_result"]["has_error"] else None
            }
        except Exception as ex:
            result = {
                "entity_name": entity_name,
                "has_error": True,
                "started_at": None,
                "ended_at": utc_now_iso(),
                "duration_seconds": None,
                "error_message": str(ex),
                "error_trace": traceback.format_exc()
            }

        results.append(result)

        if fail_group_on_error and result["has_error"]:
            print(f"Fail-fast enabled. Failure detected for entity: {entity_name}")
            # Note: already-started futures cannot be safely cancelled if running.
            # We break collection logic here, but running notebooks may still continue.
            break

group_ended_at = utc_now_iso()
group_duration_seconds = round(time.time() - group_start_time, 2)

group_result = {
    "has_error": max([e["has_error"] for e in results]),
    "group_started_at": group_started_at,
    "group_ended_at": group_ended_at,
    "group_duration_seconds": group_duration_seconds,
    "fail_group_on_error": fail_group_on_error,
    "entities_processed": results,
}

# print(group_result)
dbutils.notebook.exit(json.dumps(group_result))