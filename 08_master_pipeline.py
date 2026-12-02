# Databricks notebook source
# MAGIC %md
# MAGIC # 08 - Master pipeline orchestration
# MAGIC Import these notebooks into the same Databricks Workspace folder, then set notebook_root to that folder's path.
# COMMAND ----------
dbutils.widgets.text("catalog_name", "main")
dbutils.widgets.text("schema_name", "ecommerce")
dbutils.widgets.text("volume_name", "lakehouse_vol")
dbutils.widgets.text("source_folder", "Raw_DS")
dbutils.widgets.text("load_mode", "FULL")
dbutils.widgets.text("notebook_root", "/Shared/ecommerce_assignment_02/notebooks")
dbutils.widgets.text("run_validation", "true")
dbutils.widgets.text("min_fact_rows", "1")
dbutils.widgets.text("timeout_seconds", "3600")
catalog_name = dbutils.widgets.get("catalog_name").strip()
schema_name = dbutils.widgets.get("schema_name").strip()
volume_name = dbutils.widgets.get("volume_name").strip()
source_folder = dbutils.widgets.get("source_folder").strip()
load_mode = dbutils.widgets.get("load_mode").strip().upper()
notebook_root = dbutils.widgets.get("notebook_root").rstrip("/")
run_validation = dbutils.widgets.get("run_validation").strip().lower() == "true"
min_fact_rows = dbutils.widgets.get("min_fact_rows").strip()
timeout_seconds = int(dbutils.widgets.get("timeout_seconds"))
if load_mode != "FULL":
    raise ValueError("This starter project implements FULL rebuilds. Do not pass INCREMENTAL until incremental logic is added.")
common = {
    "catalog_name": catalog_name,
    "schema_name": schema_name,
}
def run_notebook(name, extra=None):
    params = dict(common)
    params.update(extra or {})
    print(f"Starting {name} with params: {params}")
    result = dbutils.notebook.run(f"{notebook_root}/{name}", timeout_seconds, params)
    print(f"Completed {name}: {result}")
    return result
run_notebook("01_bronze_ingestion", {
    "volume_name": volume_name, "source_folder": source_folder, "load_mode": load_mode
})
run_notebook("02_silver_transformation", {
    "volume_name": volume_name, "fail_on_bad_keys": "true"
})
run_notebook("03_scd_type2")
run_notebook("04_fact_sales")
run_notebook("05_gold_aggregations")
if run_validation:
    run_notebook("06_data_quality", {"min_fact_rows": min_fact_rows})
run_notebook("07_delta_time_travel_rollback")
dbutils.notebook.exit("MASTER_PIPELINE_SUCCESS")
