# Databricks notebook source
# MAGIC %md
# MAGIC # 06 - Data quality checks
# MAGIC Fails the notebook when required validations fail.
# COMMAND ----------
from pyspark.sql import functions as F
dbutils.widgets.text("catalog_name", "main")
dbutils.widgets.text("schema_name", "ecommerce")
dbutils.widgets.text("min_fact_rows", "1")
catalog_name = dbutils.widgets.get("catalog_name").strip()
schema_name = dbutils.widgets.get("schema_name").strip()
min_fact_rows = int(dbutils.widgets.get("min_fact_rows"))
errors = []
def check(condition, message):
    if condition:
        print(f"PASS: {message}")
    else:
        errors.append(message)
        print(f"FAIL: {message}")
fact = spark.table(f"{catalog_name}.{schema_name}.fact_sales")
row_count = fact.count()
check(row_count >= min_fact_rows, f"fact_sales row count {row_count} >= {min_fact_rows}")
null_keys = fact.filter(
    F.col("order_id").isNull() |
    F.col("order_item_id").isNull() |
    F.col("product_id").isNull()
).count()
check(null_keys == 0, f"fact_sales required-key null count is {null_keys}")
duplicate_grain = (fact.groupBy("order_id", "order_item_id")
                   .count().filter(F.col("count") > 1).count())
check(duplicate_grain == 0, f"duplicate order-item grain groups = {duplicate_grain}")
bad_revenue = fact.filter(
    F.col("price").isNull() | F.col("freight_value").isNull() |
    (F.abs(F.col("revenue") - (F.col("price") + F.col("freight_value"))) > F.lit(0.01))
).count()
check(bad_revenue == 0, f"invalid/null revenue rows = {bad_revenue}")
for table, key in [("customers", "customer_id"), ("products", "product_id"), ("orders", "order_id")]:
    df = spark.table(f"{catalog_name}.{schema_name}.{table}")
    nulls = df.filter(F.col(key).isNull()).count()
    check(nulls == 0, f"{table}.{key} null count = {nulls}")
if errors:
    raise ValueError("DATA QUALITY FAILED: " + " | ".join(errors))
print("DATA_QUALITY_SUCCESS")
