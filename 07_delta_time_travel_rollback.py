# Databricks notebook source
# MAGIC %md
# MAGIC # 07 - Delta Time Travel and rollback
# MAGIC Uses a dedicated demo table so the production fact_sales table is not damaged.
# COMMAND ----------
from pyspark.sql import functions as F
dbutils.widgets.text("catalog_name", "main")
dbutils.widgets.text("schema_name", "ecommerce")
catalog_name = dbutils.widgets.get("catalog_name").strip()
schema_name = dbutils.widgets.get("schema_name").strip()
source_name = f"{catalog_name}.{schema_name}.fact_sales"
demo_name = f"{catalog_name}.{schema_name}.rollback_demo"
spark.sql(f"CREATE OR REPLACE TABLE {demo_name} USING DELTA AS SELECT * FROM {source_name}")
history_before = spark.sql(f"DESCRIBE HISTORY {demo_name}")
display(history_before)
version_before = (history_before
                  .select("version")
                  .orderBy(F.col("version").desc())
                  .first()["version"])
print(f"Saved baseline version: {version_before}")
# Simulate an incorrect destructive operation on the dedicated demo table only.
spark.sql(f"DELETE FROM {demo_name} WHERE order_id IS NOT NULL")
print("Rows after simulated incorrect delete:", spark.table(demo_name).count())
spark.sql(f"RESTORE TABLE {demo_name} TO VERSION AS OF {version_before}")
restored_count = spark.table(demo_name).count()
source_count = spark.table(source_name).count()
print(f"Restored demo count={restored_count}; source fact count={source_count}")
if restored_count != source_count:
    raise ValueError("Rollback validation failed: restored row count differs from fact_sales.")
display(spark.sql(f"DESCRIBE HISTORY {demo_name}"))
print("TIME_TRAVEL_ROLLBACK_SUCCESS")
