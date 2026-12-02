# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver standardization
# MAGIC Explicitly casts important fields, deduplicates records, handles invalid required keys, and creates managed Delta tables.
# COMMAND ----------
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, IntegerType, TimestampType
dbutils.widgets.text("catalog_name", "main")
dbutils.widgets.text("schema_name", "ecommerce")
dbutils.widgets.text("volume_name", "lakehouse_vol")
dbutils.widgets.text("fail_on_bad_keys", "true")
catalog_name = dbutils.widgets.get("catalog_name").strip()
schema_name = dbutils.widgets.get("schema_name").strip()
volume_name = dbutils.widgets.get("volume_name").strip()
fail_on_bad_keys = dbutils.widgets.get("fail_on_bad_keys").strip().lower() == "true"
base_path = f"/Volumes/{catalog_name}/{schema_name}/{volume_name}/bronze"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.{schema_name}")
def read_bronze(name):
    return spark.read.parquet(f"{base_path}/{name}")

def write_delta(df, table_name):
    full_name = f"{catalog_name}.{schema_name}.{table_name}"
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true").saveAsTable(full_name))
    print(f"Wrote {full_name}: {df.count()} rows")

orders = read_bronze("orders")
for c in ["order_purchase_timestamp", "order_approved_at",
          "order_delivered_carrier_date", "order_delivered_customer_date",
          "order_estimated_delivery_date"]:
    if c in orders.columns:
        orders = orders.withColumn(c, F.to_timestamp(F.col(c)))
orders = orders.dropDuplicates(["order_id"])
if fail_on_bad_keys and orders.filter(F.col("order_id").isNull()).limit(1).count():
    raise ValueError("orders contains null order_id")
write_delta(orders, "orders")

items = read_bronze("order_items")
items = (items.withColumn("order_item_id", F.col("order_item_id").cast(IntegerType()))
         .withColumn("price", F.col("price").cast(DecimalType(18, 2)))
         .withColumn("freight_value", F.col("freight_value").cast(DecimalType(18, 2)))
         .dropDuplicates(["order_id", "order_item_id"]))
if fail_on_bad_keys and items.filter(F.col("order_id").isNull() | F.col("order_item_id").isNull()).limit(1).count():
    raise ValueError("order_items contains null grain keys")
write_delta(items, "order_items")

customers = read_bronze("customers").dropDuplicates(["customer_id"])
if fail_on_bad_keys and customers.filter(F.col("customer_id").isNull()).limit(1).count():
    raise ValueError("customers contains null customer_id")
write_delta(customers, "customers")

products = read_bronze("products").dropDuplicates(["product_id"])
if "product_name_lenght" in products.columns:
    products = products.withColumn("product_name_lenght", F.col("product_name_lenght").cast(IntegerType()))
if "product_description_lenght" in products.columns:
    products = products.withColumn("product_description_lenght", F.col("product_description_lenght").cast(IntegerType()))
if "product_photos_qty" in products.columns:
    products = products.withColumn("product_photos_qty", F.col("product_photos_qty").cast(IntegerType()))
for c in ["product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"]:
    if c in products.columns:
        products = products.withColumn(c, F.col(c).cast(DecimalType(18, 2)))
if fail_on_bad_keys and products.filter(F.col("product_id").isNull()).limit(1).count():
    raise ValueError("products contains null product_id")
write_delta(products, "products")

payments = read_bronze("payments")
payments = (payments.withColumn("payment_sequential", F.col("payment_sequential").cast(IntegerType()))
            .withColumn("payment_installments", F.col("payment_installments").cast(IntegerType()))
            .withColumn("payment_value", F.col("payment_value").cast(DecimalType(18, 2)))
            .dropDuplicates())
if fail_on_bad_keys and payments.filter(F.col("order_id").isNull()).limit(1).count():
    raise ValueError("payments contains null order_id")
write_delta(payments, "payments")
print("SILVER_TRANSFORMATION_SUCCESS")
