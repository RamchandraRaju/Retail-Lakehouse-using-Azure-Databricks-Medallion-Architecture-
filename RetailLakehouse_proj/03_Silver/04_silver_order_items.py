# Databricks notebook source
# MAGIC %md
# MAGIC ## SILVER ORDER ITEMS

# COMMAND ----------

### HLD

#  Configuration
#         ↓
# Imports
#         ↓
# Read Bronze Table
#         ↓
# Data Profiling
#         ↓
# Cleaning
#         ↓
# Business Transformations
#         ↓
# Data Quality Checks
#         ↓
# Write Silver Delta
#         ↓
# SQL Validation

# COMMAND ----------

 ### LLD 
# Bronze Order Items
#         │
#         ▼
# Read Delta Table
#         │
#         ▼
# Data Profiling
#         │
#         ▼
# Check Duplicate Composite Key
#         │
#         ▼
# Remove Duplicate Records
#         │
#         ▼
# Validate Primary Keys
#         │
#         ▼
# Remove Invalid Monetary Values
#         │
#         ▼
# Create Total Amount
#         │
#         ▼
# Round Monetary Columns
#         │
#         ▼
# Write Silver Delta
#         │
#         ▼
# SQL Validation

# COMMAND ----------

# MAGIC %md
# MAGIC ### Configuration 

# COMMAND ----------

# Configuration 


CATALOG = 'retail_catalog'
SOURCE_SCHEMA = 'bronze'
TARGET_SCHEMA = 'silver'

TABLE_NAME = 'order_items'


SOURCE_TABLE = f"{CATALOG}.{SOURCE_SCHEMA}.{TABLE_NAME}"
TARGET_TABLE = f"{CATALOG}.{TARGET_SCHEMA}.{TABLE_NAME}"


# COMMAND ----------

# MAGIC %md
# MAGIC ### Imports

# COMMAND ----------

# Imports

from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

order_items_df = spark.table(SOURCE_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data Profiling

# COMMAND ----------

# Data Profiling
order_items_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Check Duplicate orders_id

# COMMAND ----------

order_items_df.groupBy(col('order_id'),col('order_item_id')).count().filter(col('count')>1).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Check NULL order_id

# COMMAND ----------

order_items_df = order_items_df.filter(col('order_id').isNotNull())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Check NULL Product_id

# COMMAND ----------

order_items_df = order_items_df.filter(col('product_id').isNotNull())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Remove Invalid Monetary Values

# COMMAND ----------

# MAGIC %md
# MAGIC An item cannot have:
# MAGIC
# MAGIC Negative Price
# MAGIC Negative Freight
# MAGIC
# MAGIC These indicate invalid data.

# COMMAND ----------

order_items_df = order_items_df.filter((col('price') >= 0) & (col('freight_value') >= 0))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Total Amount

# COMMAND ----------

order_items_df = order_items_df.withColumn('Total_Amount', col('price')+col('freight_value'))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Round Monetary Columns

# COMMAND ----------

# MAGIC %md
# MAGIC Currency values should have a consistent precision.

# COMMAND ----------

order_items_df = order_items_df\
                            .withColumn('price',round(col('price'),2))\
                            .withColumn('freight_value', round(col('freight_value'),2))\
                            .withColumn('Total_Amount',round(col('Total_Amount'),2))

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ###  Write to Silver Delta Table

# COMMAND ----------

order_items_df.write.format('delta').mode('overwrite').saveAsTable(TARGET_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ### SQL validations

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM retail_catalog.silver.order_items
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validate Negative Prices

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM retail_catalog.silver.order_items
# MAGIC WHERE price < 0;

# COMMAND ----------

#                     SILVER LAYER
# ┌──────────────────────────────────────────┐
# │ 01_silver_customers        ✅ Completed  │
# │ 02_silver_products         ✅ Completed  │
# │ 03_silver_orders           ✅ Completed  │
# │ 04_silver_order_items      ✅ Completed  │
# └──────────────────────────────────────────┘
#                     │
#                     ▼
#         Ready for Gold Layer 🚀