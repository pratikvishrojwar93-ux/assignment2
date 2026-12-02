# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - SCD Type 2 dimensions
# MAGIC Maintains history for customer and product descriptive attributes.
# COMMAND ----------
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window
dbutils.widgets.text("catalog_name", "main")
dbutils.widgets.text("schema_name", "ecommerce")
catalog_name = dbutils.widgets.get("catalog_name").strip()
schema_name = dbutils.widgets.get("schema_name").strip()
now = F.current_timestamp()
def apply_scd2(source_table, key, target_table):
    source = spark.table(f"{catalog_name}.{schema_name}.{source_table}")
    # One incoming row per business key is required for deterministic SCD processing.
    source = source.dropDuplicates([key])
    excluded = {key}
    descriptive = [c for c in source.columns if c not in excluded]
    if not descriptive:
        raise ValueError(f"No descriptive columns found for {source_table}")
    hash_expr = F.sha2(F.concat_ws("||", *[
        F.coalesce(F.col(c).cast("string"), F.lit("<NULL>")) for c in descriptive
    ]), 256)
    staged = source.withColumn("_attribute_hash", hash_expr)
    target_name = f"{catalog_name}.{schema_name}.{target_table}"
    if not spark.catalog.tableExists(target_name):
        initial = (staged.withColumn("effective_start_date", F.current_timestamp())
                   .withColumn("effective_end_date", F.to_timestamp(F.lit("9999-12-31 23:59:59")))
                   .withColumn("is_Active", F.lit(True)))
        (initial.write.format("delta").mode("overwrite").saveAsTable(target_name))
        print(f"Initialized {target_name} with {initial.count()} rows")
        return
    target = spark.table(target_name)
    active = target.filter(F.col("is_Active") == True).select(key, "_attribute_hash")
    changed = (staged.alias("s").join(active.alias("t"), key, "inner")
               .filter(F.col("s._attribute_hash") != F.col("t._attribute_hash"))
               .select(F.col(f"s.{key}").alias(key)).distinct())
    # Expire active versions whose attributes changed.
    if changed.limit(1).count():
        changed.createOrReplaceTempView("_scd_changed_keys")
        spark.sql(f"""
            MERGE INTO {target_name} AS t
            USING _scd_changed_keys AS c
            ON t.{key} = c.{key} AND t.is_Active = true
            WHEN MATCHED THEN UPDATE SET
              t.is_Active = false,
              t.effective_end_date = current_timestamp()
        """)
    # Insert new keys and new versions for changed keys; unchanged active rows are skipped.
    active_after = (spark.table(target_name).filter(F.col("is_Active") == True)
                    .select(key, "_attribute_hash"))
    new_rows = (staged.alias("s").join(active_after.alias("t"), key, "left")
                .filter(F.col(f"t.{key}").isNull() |
                        (F.col("s._attribute_hash") != F.col("t._attribute_hash")))
                .select("s.*"))
    if new_rows.limit(1).count():
        inserts = (new_rows.withColumn("effective_start_date", F.current_timestamp())
                   .withColumn("effective_end_date", F.to_timestamp(F.lit("9999-12-31 23:59:59")))
                   .withColumn("is_Active", F.lit(True)))
        inserts.write.format("delta").mode("append").saveAsTable(target_name)
    print(f"SCD2 completed for {target_name}")
apply_scd2("customers", "customer_id", "dim_customers_scd2")
apply_scd2("products", "product_id", "dim_products_scd2")
print("SCD_TYPE2_SUCCESS")
