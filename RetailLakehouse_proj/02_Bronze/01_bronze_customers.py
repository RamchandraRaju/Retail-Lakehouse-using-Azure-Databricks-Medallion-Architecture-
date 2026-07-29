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
TABLE_NAME = 'customers'
SOURCE_PATH = "/Volumes/retail_catalog/bronze/raw_data/customers/olist_customers_dataset.csv"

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


customer_schema = StructType([

    StructField("customer_id",StringType() , False),
    StructField('customer_unique_id',StringType() , False),
    StructField('customer_zip_code_prefix', IntegerType() , True),
    StructField('customer_city',StringType(),True),
    StructField('customer_state',StringType(), True)

    
    ])

# COMMAND ----------

# MAGIC %md
# MAGIC ###  Read Customers Data

# COMMAND ----------

# Read Customers Data
customers_df = spark.read.format('csv')\
                       .option('header',True)\
                       .schema(customer_schema)\
                       .load(SOURCE_PATH)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Validation of DF

# COMMAND ----------

#display(customers_df)
# customers_df.printSchema()
# customers_df.count()
# customers_df.describe().display()


# COMMAND ----------

# MAGIC %md
# MAGIC ### Add Audit Columns

# COMMAND ----------


# Add Audit Columns

customers_df = customers_df.withColumn('ingestion_timestamp',current_timestamp())\
                           .withColumn("source_file", col("_metadata.file_path"))\
                           .withColumn('load_date',current_date())   


# COMMAND ----------

# MAGIC %md
# MAGIC ###  Write to Bronze Delta Table

# COMMAND ----------

# Write to Bronze Delta Table

customers_df.write.format('delta').mode('overwrite').saveAsTable(TARGET_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Run SQL validation

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from retail_catalog.bronze.customers limit 10

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE retail_catalog.bronze.customers;