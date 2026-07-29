# Databricks notebook source
# MAGIC %md
# MAGIC ### Project Structure creation

# COMMAND ----------

# | Layer         | Technology           |
# | ------------- | -------------------- |
# | Bronze        | PySpark              |
# | Silver        | PySpark              |
# | Gold          | PySpark              |
# | Validation    | SQL                  |
# | Analytics     | SQL                  |
# | SQL Warehouse | SQL                  |
# | Reporting     | SQL                  |
# | Storage       | Delta Lake           |
# | Governance    | Unity Catalog        |
# | Raw Files     | Databricks Volumes   |
# | Orchestration | Databricks Workflows |

# COMMAND ----------

# RetailLakehouse/
# │
# ├── Workspace
# │   ├── 01_Setup
# │   ├── 02_Bronze
# │   ├── 03_Silver
# │   ├── 04_Gold
# │   ├── 05_SQL
# │   ├── 06_Workflows
# │   └── Utils
# │
# ├── Unity Catalog
# │   └── retail_catalog
# │       ├── bronze
# │       ├── silver
# │       └── gold
# │
# └── Volume
#     └── raw_data
#         ├── customers
#         ├── products
#         └── orders

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS retail_catalog;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS retail_catalog.bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS retail_catalog.silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS retail_catalog.gold;

# COMMAND ----------

spark.sql("SHOW SCHEMAS IN retail_catalog").show()

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS retail_catalog.bronze.raw_data