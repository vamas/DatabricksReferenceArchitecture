# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "1"
# dependencies = [
#   "pyyaml",
#   "/Workspace/Users/vmasyakin@wayfindercorp.com/WayfinderDatabricksReferenceArchitecture/libs/fabric_quick_start-0.3.6-py3-none-any.whl",
# ]
# ///
import json
import time
import traceback
import uuid
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

# COMMAND ----------

dbutils.widgets.text("application_name", "", "Application name")
application_name = dbutils.widgets.get("application_name")

dbutils.widgets.text("correlation_id", "", "Correlation ID (leave blank to auto-generate)")
correlation_id = dbutils.widgets.get("correlation_id") or str(uuid.uuid4())

# COMMAND ----------

# MAGIC %run ../control/NB_BI_BIControlConnector

# COMMAND ----------

entity_groups = connector.get_load_groups(
    application_name=application_name,
    correlation_id=correlation_id,
    job_name="NB_BI_ExecuteApplication",
)

# COMMAND ----------

entity_groups

# COMMAND ----------

entity_groups_list = entity_groups
# entity_groups_list = json.loads(entity_groups)
has_error = False

for group in entity_groups_list:
    entities = group["entities"]
    max_parallel_entities = int(group["max_parallel_entities"])
    fail_group_on_error = bool(group["fail_group_on_error"])
    result_json_str = dbutils.notebook.run(
            "./NB_BI_ExecuteGroupOfEntities",
            timeout_seconds=3600,
            arguments={
                "entity_group": json.dumps(entities),
                "max_parallel_entities": str(max_parallel_entities),
                "fail_group_on_error": str(fail_group_on_error)
            }
        )
    result = json.loads(result_json_str)
    if not result["has_error"]:
        print(f"✅ Group [{group['group']}] executed successfully.")  
    if result["has_error"] and fail_group_on_error:
        print(f"❌ Critical error executing group [{group['group']}]. Stopping execution.")
        has_error = True
        break
    elif result["has_error"] and (not fail_group_on_error):
        print(f"⚠️ Non-critical error executing group [{group['group']}]. Continue execution.")

if has_error:
    app_result = {
        "has_error": True
    }
    print(json.dumps(result, indent=2))
    # This is what makes the Databricks Job task fail
    raise
else:
    app_result = {
        "has_error": False
    }

dbutils.notebook.exit(json.dumps(app_result))        
