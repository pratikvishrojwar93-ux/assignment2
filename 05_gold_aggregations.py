# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Gold business aggregations
# COMMAND ----------
from pyspark.sql import functions as F
dbutils.widgets.text("catalog_name", "main")
dbutils.widgets.text("schema_name", "ecommerce")
catalog_name = dbutils.widgets.get("catalog_name").strip()
schema_name = dbutils.widgets.get("schema_name").strip()
fact = spark.table(f"{catalog_name}.{schema_name}.fact_sales")
def save_gold(df, table):
    full_name = f"{catalog_name}.{schema_name}.{table}"
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(full_name)
    print(f"Created {full_name}: {df.count()} rows")
sales_by_state = (fact.groupBy("customer_state")
                  .agg(F.sum("revenue").alias("total_revenue"),
                       F.countDistinct("order_id").alias("order_count"),
                       F.count("*").alias("order_item_count")))
save_gold(sales_by_state, "gold_sales_by_state")
top_products = (fact.groupBy("product_id", "product_category_name")
                .agg(F.sum("revenue").alias("total_revenue"),
                     F.count("*").alias("order_item_count"))
                .orderBy(F.desc("total_revenue")))
save_gold(top_products, "gold_top_products")
daily_trends = (fact.groupBy("order_date")
                .agg(F.sum("revenue").alias("total_revenue"),
                     F.countDistinct("order_id").alias("order_count"),
                     F.count("*").alias("order_item_count"))
                .orderBy("order_date"))
save_gold(daily_trends, "gold_daily_sales_trends")
monthly_trends = (fact.filter(F.col("order_date").isNotNull())
                  .withColumn("order_month", F.date_trunc("month", F.col("order_date")))
                  .groupBy("order_month")
                  .agg(F.sum("revenue").alias("total_revenue"),
                       F.countDistinct("order_id").alias("order_count")))
save_gold(monthly_trends, "gold_monthly_sales_trends")
print("GOLD_AGGREGATIONS_SUCCESS")
