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
TABLE_NAME = 'products'
SOURCE_PATH = "/Volumes/retail_catalog/bronze/raw_data/products/olist_products_dataset.csv"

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


products_schema = StructType([
    StructField("product_id", StringType(), False),
    StructField("product_category_name", StringType(), True),
    StructField("product_name_lenght", IntegerType(), True),
    StructField("product_description_lenght", IntegerType(), True),
    StructField("product_photos_qty", IntegerType(), True),
    StructField("product_weight_g", IntegerType(), True),
    StructField("product_length_cm", IntegerType(), True),
    StructField("product_height_cm", IntegerType(), True),
    StructField("product_width_cm", IntegerType(), True)
])

# COMMAND ----------

# MAGIC %md
# MAGIC ###  Read Products Data

# COMMAND ----------

# Read Products Data
products_df = spark.read.format('csv')\
                       .option('header',True)\
                       .schema(products_schema)\
                       .load(SOURCE_PATH)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Validation of DF

# COMMAND ----------

#display(products_df)
# products_df.printSchema()
# products_df.count()
# products_df.describe().display()


# COMMAND ----------

# MAGIC %md
# MAGIC ### Add Audit Columns

# COMMAND ----------


# Add Audit Columns

products_df = products_df.withColumn('ingestion_timestamp',current_timestamp())\
                           .withColumn("source_file", col("_metadata.file_path"))\
                           .withColumn('load_date',current_date())   


# COMMAND ----------

# MAGIC %md
# MAGIC ###  Write to Bronze Delta Table

# COMMAND ----------

# Write to Bronze Delta Table

products_df.write.format('delta').mode('overwrite').saveAsTable(TARGET_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Run SQL validation

# COMMAND ----------

# DBTITLE 1,s
# MAGIC %sql
# MAGIC select * from retail_catalog.bronze.products limit 10

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE retail_catalog.bronze.products;