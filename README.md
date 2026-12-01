# Azure Data Engineering Assignment 02
## End-to-End Databricks Lakehouse

This project is based on the assignment brief requiring Unity Catalog, Managed Volumes, Bronze Parquet, Silver managed Delta tables, SCD Type 2, a sales fact table, Gold aggregations, data quality, Delta Time Travel/rollback, notebook orchestration, and a Databricks Job.

## Architecture
Raw CSV -> Bronze Parquet -> Silver Delta -> SCD Type 2 dimensions + fact_sales -> Gold aggregations -> Data quality and recovery -> Master notebook / Job.

## Required input datasets
Place only these five CSV files in `/Volumes/<catalog>/<schema>/<volume>/Raw_DS/`:
- `olist_orders_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_customers_dataset.csv`
- `olist_products_dataset.csv`
- `olist_order_payments_dataset.csv`

Do not use sellers, geolocation, or translation datasets for this assignment.

## Workspace requirements
- Databricks workspace with Unity Catalog enabled
- Permission to create/use the required schema, managed volume, and managed Delta tables
- Supported Databricks compute
- The five source CSV files uploaded to the required managed volume

The assignment prohibits external cloud storage and DBFS mounts. Use the managed volume path only.

## Notebook order
1. `notebooks/01_bronze_ingestion.py`
2. `notebooks/02_silver_transformation.py`
3. `notebooks/03_scd_type2.py`
4. `notebooks/04_fact_sales.py`
5. `notebooks/05_gold_aggregations.py`
6. `notebooks/06_data_quality.py`
7. `notebooks/07_delta_time_travel_rollback.py`
8. `notebooks/08_master_pipeline.py`

Import the source files into a Databricks Workspace folder before running them. These `.py` files use Databricks notebook source conventions and widgets. GitHub stores the code; it does not execute it.

## Dynamic parameters
The notebooks use widgets for catalog, schema, volume, source folder, validation options, and run settings. The master notebook passes values using `dbutils.notebook.run()`.

## Important implementation notes
- The starter pipeline is a full-load/rebuild implementation, not an incremental CDC implementation.
- SCD2 keeps an active version and expires it when a descriptive attribute hash changes. A rerun against unchanged source data should not create new versions.
- Payment values are aggregated at order level before joining to order items, to avoid multiplying fact rows when an order has multiple payments.
- Time Travel/rollback uses a separate `rollback_demo` table to avoid deleting from `fact_sales`.
- Validate all code in your actual Databricks workspace. Permissions, runtime version, and workspace paths can differ.
- Update `docs/validation_results.md` with actual observed results.

## Job
See `jobs/job_configuration.md`. Configure the actual notebook path and a suitable compute resource in your workspace before creating the Job.
