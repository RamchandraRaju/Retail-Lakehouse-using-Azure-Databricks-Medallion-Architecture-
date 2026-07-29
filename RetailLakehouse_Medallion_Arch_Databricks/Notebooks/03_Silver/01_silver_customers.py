# Databricks notebook source
# Configuration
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

# MAGIC %md
# MAGIC %md
# MAGIC ### Configuration

# COMMAND ----------

# Configuration 


CATALOG = 'retail_catalog'
SOURCE_SCHEMA = 'bronze'
TARGET_SCHEMA = 'silver'

TABLE_NAME = 'customers'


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

# MAGIC %md
# MAGIC ### Read Bronze Table

# COMMAND ----------

customers_df = spark.table(SOURCE_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data Profiling

# COMMAND ----------

# Data Profiling
customers_df.printSchema()
customers_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cleaning

# COMMAND ----------

customers_df = customers_df.dropDuplicates()

# COMMAND ----------

customers_df.filter(col('customer_id').isNull()).count()

# COMMAND ----------

customers_df.groupBy(col('customer_id')).count().filter(col('count')>1).display()

# COMMAND ----------

customers_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(TARGET_TABLE)