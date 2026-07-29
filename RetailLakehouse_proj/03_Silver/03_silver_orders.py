# Databricks notebook source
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

   ### LLD
   
    #                 Bronze Layer
    #      retail_catalog.bronze.orders
    #                  │
    #                  ▼
    #           Read Delta Table
    #                  │
    #                  ▼
    #            Data Profiling
    #                  │
    #                  ▼
    #   Check Duplicate order_id Records
    #                  │
    #                  ▼
    #     Remove Duplicate Records
    #                  │
    #                  ▼
    #  Validate NULL order_id Records
    #                  │
    #                  ▼
    #     Standardize order_status
    #       (trim + lowercase)
    #                  │
    #                  ▼
    #              
    #   Calculate Business Metrics
    #   approval_days
    #   delivery_days
    #   delivery_delay_days
    #                  │
    #                  ▼
    #   Classify Delivery Status
    #   Early / On Time / Late
    #                  │
    #                  ▼
    #   Validate Business Rules
    #                  │
    #                  ▼
    #   Write Silver Delta Table
    #                  │
    #                  ▼
    #       SQL Validation

# COMMAND ----------

# MAGIC %md
# MAGIC ### Configuration 

# COMMAND ----------

# Configuration 


CATALOG = 'retail_catalog'
SOURCE_SCHEMA = 'bronze'
TARGET_SCHEMA = 'silver'

TABLE_NAME = 'orders'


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

orders_df = spark.table(SOURCE_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data Profiling

# COMMAND ----------

# Data Profiling
orders_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Check Duplicate orders_id

# COMMAND ----------

orders_df.groupBy(col('order_id')).count().filter(col('count')>1).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Check NULL order_id

# COMMAND ----------

orders_df = orders_df.filter(col('order_id').isNotNull())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Standardize order_status 

# COMMAND ----------

orders_df = orders_df.withColumn('order_status',lower(trim(col('order_status'))))

# COMMAND ----------

display(orders_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Calculate Processing Time

# COMMAND ----------

orders_df = orders_df.withColumn('order_approval_days',datediff(col('order_approved_at'),col('order_purchase_timestamp')))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Delivery Time

# COMMAND ----------

orders_df = orders_df.withColumn('delivery_days',datediff(col('order_purchase_timestamp'),col('order_delivered_customer_date')))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Delivery Delay

# COMMAND ----------

orders_df = orders_df.withColumn('delivery_delay_days',datediff(col('order_estimated_delivery_date'),col('order_delivered_customer_date')))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Delivery Status

# COMMAND ----------

orders_df = orders_df.withColumn('delivery_status', when(col('delivery_delay_days')<= 1 ,'Early').when(col('delivery_delay_days')<= 3 ,'On Time').otherwise('Late'))

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ###  Write to Silver Delta Table

# COMMAND ----------

orders_df.write.format('delta').mode('overwrite').saveAsTable(TARGET_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ### SQL validations

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM retail_catalog.silver.orders
# MAGIC LIMIT 10;