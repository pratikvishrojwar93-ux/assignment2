# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Sales fact table
# MAGIC Grain: one record per order item. Payments are aggregated to order level first to avoid multiplying item rows.
# COMMAND ----------
from pyspark.sql import functions as F
dbutils.widgets.text("catalog_name", "main")
dbutils.widgets.text("schema_name", "ecommerce")
catalog_name = dbutils.widgets.get("catalog_name").strip()
schema_name = dbutils.widgets.get("schema_name").strip()
orders = spark.table(f"{catalog_name}.{schema_name}.orders").alias("o")
items = spark.table(f"{catalog_name}.{schema_name}.order_items").alias("i")
customers = spark.table(f"{catalog_name}.{schema_name}.customers").alias("c")
products = spark.table(f"{catalog_name}.{schema_name}.products").alias("p")
payments = spark.table(f"{catalog_name}.{schema_name}.payments")
payment_by_order = payments.groupBy("order_id").agg(F.sum("payment_value").alias("payment_value")).alias("pay")
joined = (items.join(orders, "order_id", "left")
          .join(customers, F.col("o.customer_id") == F.col("c.customer_id"), "left")
          .join(products, F.col("i.product_id") == F.col("p.product_id"), "left")
          .join(payment_by_order, "order_id", "left"))
fact = joined.select(
    F.col("order_id"),
    F.col("order_item_id"),
    F.col("c.customer_id").alias("customer_id"),
    F.col("i.product_id").alias("product_id"),
    F.col("order_purchase_timestamp"),
    F.to_date(F.col("order_purchase_timestamp")).alias("order_date"),
    F.col("price").cast("decimal(18,2)").alias("price"),
    F.col("freight_value").cast("decimal(18,2)").alias("freight_value"),
    (F.col("price") + F.col("freight_value")).cast("decimal(18,2)").alias("revenue"),
    F.col("customer_state"),
    F.col("product_category_name"),
    F.col("payment_value").cast("decimal(18,2)").alias("payment_value"),
    F.col("order_status"),
    F.current_date().alias("load_date")
)
target = f"{catalog_name}.{schema_name}.fact_sales"
(fact.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target))
print(f"Created {target}: {fact.count()} rows")
print("FACT_SALES_SUCCESS")
