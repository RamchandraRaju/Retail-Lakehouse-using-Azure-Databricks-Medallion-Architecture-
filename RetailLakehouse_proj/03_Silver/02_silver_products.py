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

# Read Bronze Products
#         ↓
# Data Profiling
#         ↓
# Check Duplicate product_id
#         ↓
# Check NULL product_id
#         ↓
# Rename typo columns
#         ↓
# Replace "_" with " " in product_category_name
#         ↓
# Write Silver
#         ↓
# SQL Validation

# COMMAND ----------

# MAGIC %md
# MAGIC ### Configuration 

# COMMAND ----------

# Configuration 


CATALOG = 'retail_catalog'
SOURCE_SCHEMA = 'bronze'
TARGET_SCHEMA = 'silver'

TABLE_NAME = 'products'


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

products_df = spark.table(SOURCE_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data Profiling

# COMMAND ----------

# Data Profiling
products_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Check Duplicate product_id

# COMMAND ----------

products_df.groupBy(col('product_id')).count().filter(col('count')>1).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Check NULL product_id

# COMMAND ----------

products_df = products_df.filter(col('product_id').isNotNull())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Rename typo columns

# COMMAND ----------

products_df = products_df.withColumnRenamed('product_name_lenght','product_name_length')\
           .withColumnRenamed('product_description_lenght','product_description_length')

# COMMAND ----------

products_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Replace "_" with " " in product_category_name
# MAGIC

# COMMAND ----------

products_df = products_df.withColumn('product_category_name', regexp_replace(col('product_category_name'),'_',' '))

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ###  Write to Silver Delta Table

# COMMAND ----------

products_df.write.format('delta').mode('overwrite').saveAsTable(TARGET_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ### SQL validations

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM retail_catalog.silver.products
# MAGIC LIMIT 10;