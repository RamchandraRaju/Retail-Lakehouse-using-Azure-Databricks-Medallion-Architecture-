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
TABLE_NAME = 'order_items'
SOURCE_PATH = "/Volumes/retail_catalog/bronze/raw_data/orders/olist_order_items_dataset.csv"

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


order_items_schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("order_item_id", IntegerType(), False),
    StructField("product_id", StringType(), False),
    StructField("seller_id", StringType(), False),
    StructField("shipping_limit_date", TimestampType(), True),
    StructField("price", DoubleType(), True),
    StructField("freight_value", DoubleType(), True)
])

# COMMAND ----------

# MAGIC %md
# MAGIC ###  Read Order Items Data

# COMMAND ----------

# Read Order items Data
order_items_df = spark.read.format('csv')\
                       .option('header',True)\
                       .schema(order_items_schema)\
                       .load(SOURCE_PATH)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Validation of DF

# COMMAND ----------

#display(order_items_df)
# order_items_df.printSchema()
# order_items_df.count()
# order_items_df.describe().display()


# COMMAND ----------

# MAGIC %md
# MAGIC ### Add Audit Columns

# COMMAND ----------


# Add Audit Columns

order_items_df = order_items_df.withColumn('ingestion_timestamp',current_timestamp())\
                           .withColumn("source_file", col("_metadata.file_path"))\
                           .withColumn('load_date',current_date())   


# COMMAND ----------

# MAGIC %md
# MAGIC ###  Write to Bronze Delta Table

# COMMAND ----------

# Write to Bronze Delta Table

order_items_df.write.format('delta').mode('overwrite').saveAsTable(TARGET_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Run SQL validation

# COMMAND ----------

# DBTITLE 1,s
# MAGIC %sql
# MAGIC select * from retail_catalog.bronze.order_items limit 10

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE retail_catalog.bronze.order_items;