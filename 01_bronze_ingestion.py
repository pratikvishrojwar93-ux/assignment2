# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze ingestion
# MAGIC Reads the five required CSVs and writes Parquet without business transformations.
# COMMAND ----------
dbutils.widgets.text("catalog_name", "main")
dbutils.widgets.text("schema_name", "ecommerce")
dbutils.widgets.text("volume_name", "lakehouse_vol")
dbutils.widgets.text("source_folder", "Raw_DS")
dbutils.widgets.text("load_mode", "FULL")
catalog_name = dbutils.widgets.get("catalog_name").strip()
schema_name = dbutils.widgets.get("schema_name").strip()
volume_name = dbutils.widgets.get("volume_name").strip()
source_folder = dbutils.widgets.get("source_folder").strip()
load_mode = dbutils.widgets.get("load_mode").strip().upper()
if load_mode != "FULL":
    raise ValueError("Bronze ingestion in this assignment supports FULL mode only.")
base_path = f"/Volumes/{catalog_name}/{schema_name}/{volume_name}"
raw_path = f"{base_path}/{source_folder}"
bronze_path = f"{base_path}/bronze"
datasets = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
}
display(dbutils.fs.ls(raw_path))
for dataset_name, file_name in datasets.items():
    source_file = f"{raw_path}/{file_name}"
    target_folder = f"{bronze_path}/{dataset_name}"
    files_found = [x.path for x in dbutils.fs.ls(raw_path) if x.name == file_name]
    if not files_found:
        raise FileNotFoundError(f"Required input file not found: {source_file}")
    df = (spark.read.option("header", "true")
          .option("inferSchema", "false")
          .option("mode", "FAILFAST")
          .csv(source_file))
    row_count = df.count()
    (df.write.mode("overwrite").parquet(target_folder))
    print(f"{dataset_name}: read={row_count}, output={target_folder}")
print("BRONZE_INGESTION_SUCCESS")
