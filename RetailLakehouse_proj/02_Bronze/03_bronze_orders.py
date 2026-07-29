# Databricks notebook source
# %md
# raw_data/

# customers/
#     olist_customers_dataset.csv

# products/
#     olist_products_dataset.csv

# orders/
#     olist_orders_dataset.csv
#     olist_order_items_dataset.csv

# COMMAND ----------

# -----------------------------------------
# Configuration
# -----------------------------------------

# -----------------------------------------
# Imports
# -----------------------------------------

# -----------------------------------------
# Read Customers CSV
# -----------------------------------------

# -----------------------------------------
# Explore Data
# -----------------------------------------

# -----------------------------------------
# Add Audit Columns
# -----------------------------------------

# -----------------------------------------
# Write Bronze Delta Table
# -----------------------------------------

# -----------------------------------------
# Validate Load
# -----------------------------------------

# COMMAND ----------

# MAGIC %md
# MAGIC ### Configuration

# COMMAND ----------

#Configuration

CATALOG = 'retail_catalog'
SCHEMA = 'bronze'
TABLE_NAME = 'orders'
SOURCE_PATH = "/Volumes/retail_catalog/bronze/raw_data/orders/olist_orders_dataset.csv"

TARGET_TABLE = f"{CATALOG}.{SCHEMA}.{TABLE_NAME}"


# COMMAND ----------

# MAGIC %md
# MAGIC ### Imports

# COMMAND ----------

# Imports

from pyspark.sql.functions import *
from pyspark.sql.types import *


# COMMAND ----------

# MAGIC %md
# MAGIC ###  Custom Schema creation

# COMMAND ----------

# Custom Schema creation

# Here we can use inferschema as true while reading but we will define custom schema and embed it in our code

# So False means this column must always have a value — Spark will treat customer_id as NOT nullable. If True, nulls would be allowed


orders_schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("order_status", StringType(), True),
    StructField("order_purchase_timestamp", TimestampType(), True),
    StructField("order_approved_at", TimestampType(), True),
    StructField("order_delivered_carrier_date", TimestampType(), True),
    StructField("order_delivered_customer_date", TimestampType(), True),
    StructField("order_estimated_delivery_date", TimestampType(), True)
])

# COMMAND ----------

# MAGIC %md
# MAGIC ###  Read Orders Data

# COMMAND ----------

# Read Orders Data
orders_df = spark.read.format('csv')\
                       .option('header',True)\
                       .schema(orders_schema)\
                       .load(SOURCE_PATH)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Validation of DF

# COMMAND ----------

#display(orders_df)
# orders_df.printSchema()
# orders_df.count()
# orders_df.describe().display()


# COMMAND ----------

# MAGIC %md
# MAGIC ### Add Audit Columns

# COMMAND ----------


# Add Audit Columns

orders_df = orders_df.withColumn('ingestion_timestamp',current_timestamp())\
                           .withColumn("source_file", col("_metadata.file_path"))\
                           .withColumn('load_date',current_date())   


# COMMAND ----------

# MAGIC %md
# MAGIC ###  Write to Bronze Delta Table

# COMMAND ----------

# Write to Bronze Delta Table

orders_df.write.format('delta').mode('overwrite').saveAsTable(TARGET_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Run SQL validation

# COMMAND ----------

# DBTITLE 1,s
# MAGIC %sql
# MAGIC select * from retail_catalog.bronze.orders limit 10

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE retail_catalog.bronze.orders;