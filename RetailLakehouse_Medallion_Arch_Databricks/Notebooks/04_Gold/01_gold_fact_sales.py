# Databricks notebook source
#                  Silver Layer
# ────────────────────────────────────────────

# Customers
#     │
#     │ customer_id
#     ▼
# Orders
#     ▲
#     │ order_id
#     │
# Order Items
#     │
#     │ product_id
#     ▼
# Products

# ────────────────────────────────────────────
#             Join All Tables
#                     │
#                     ▼
#         Business Fact Table (fact_sales)
#                     │
#                     ▼
#       Write Gold Delta Table
#                     │
#                     ▼
#            SQL Validation

# COMMAND ----------

# 01_gold_fact_sales

# │
# ├── 1. Configuration
# ├── 2. Imports
# ├── 3. Read Silver Tables
# ├── 4. Join Tables
# ├── 5. Business Transformations
# ├── 6. Write Gold Table
# └── 7. SQL Validation

# COMMAND ----------

# MAGIC %md
# MAGIC ### Configuration

# COMMAND ----------

CATALOG = "retail_catalog"

SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

CUSTOMERS_TABLE = f'{CATALOG}.{SILVER_SCHEMA}.customers'
ORDERS_TABLE = f'{CATALOG}.{SILVER_SCHEMA}.orders'
PRODUCTS_TABLE = f'{CATALOG}.{SILVER_SCHEMA}.products'
ORDER_ITEMS_TABLE = f'{CATALOG}.{SILVER_SCHEMA}.order_items'

TARGET_TABLE = f'{CATALOG}.{GOLD_SCHEMA}.fact_sales'

# COMMAND ----------

# MAGIC %md
# MAGIC ### Imports

# COMMAND ----------

from pyspark.sql.functions import *

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Silver Tables

# COMMAND ----------

# %md
# Silver Customers
#         │
#         ▼
# customers_df

# Silver Orders
#         │
#         ▼
# orders_df

# Silver Products
#         │
#         ▼
# products_df

# Silver Order Items
#         │
#         ▼
# order_items_df

# COMMAND ----------

customer_df = spark.table(CUSTOMERS_TABLE)
orders_df = spark.table(ORDERS_TABLE)
products_df = spark.table(PRODUCTS_TABLE)
order_items_df = spark.table(ORDER_ITEMS_TABLE)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Verify Grain (Optional but Good Practice)

# COMMAND ----------

print("Customers: ",customer_df.count())
print("Orders: ",orders_df.count())
print("Products: ",products_df.count())
print("Order Items: ", order_items_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Join Tables

# COMMAND ----------

# MAGIC %md
# MAGIC           order_items_df
# MAGIC                 │
# MAGIC                 │ INNER JOIN (order_id)
# MAGIC                 ▼
# MAGIC             orders_df
# MAGIC                 │
# MAGIC                 │ LEFT JOIN (customer_id)
# MAGIC                 ▼
# MAGIC           customers_df
# MAGIC                 ▲
# MAGIC                 │
# MAGIC                 │ LEFT JOIN (product_id)
# MAGIC                 │
# MAGIC            products_df
# MAGIC                 │
# MAGIC                 ▼
# MAGIC             fact_sales_df

# COMMAND ----------

fact_sales_df =   order_items_df.join(orders_df,on='order_id',how='inner')\
                                .join(customer_df,on='customer_id',how = "left")\
                                .join(products_df,on='product_id',how='left')              
                  

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validate the Join

# COMMAND ----------

fact_sales_df.printSchema()
fact_sales_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC Also compare the row count with the driving table:

# COMMAND ----------

print("Order Items:", order_items_df.count())
print("Fact Sales:", fact_sales_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Select Required Columns 

# COMMAND ----------

# MAGIC %md
# MAGIC Select Required Columns
# MAGIC 🎯 Objective
# MAGIC
# MAGIC Create a clean, analytics-ready fact_sales DataFrame by selecting only the required columns from each Silver table.

# COMMAND ----------

# %md
# Joined DataFrame
#       │
#       ▼
# Select Required Columns
#       │
#       ▼
# Rename Columns (if required)
#       │
#       ▼
# Analytics Ready fact_sales_df

# COMMAND ----------

from pyspark.sql.functions import col

fact_sales_df = fact_sales_df.select(

    #==========================
    # Fact Columns
    #==========================

    col("order_id"),
    col("order_item_id"),
    col("customer_id"),
    col("product_id"),
    col("seller_id"),

    #==========================
    # Customer
    #==========================

    col("customer_city"),
    col("customer_state"),

    #==========================
    # Product
    #==========================

    col("product_category_name"),

    col("product_weight_g"),
    col("product_length_cm"),
    col("product_height_cm"),
    col("product_width_cm"),

    #==========================
    # Sales
    #==========================

    col("price"),

    col("freight_value"),

    col("Total_Amount").alias("total_amount"),

    #==========================
    # Order
    #==========================

    col("order_status"),

    col("order_purchase_timestamp"),

    col("order_approved_at"),

    col("order_delivered_customer_date"),

    col("order_estimated_delivery_date"),

    col("order_approval_days"),

    col("delivery_delay_days"),

    col("delivery_status")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validate

# COMMAND ----------

fact_sales_df.printSchema()

#fact_sales_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Reporting Columns

# COMMAND ----------

fact_sales_df = fact_sales_df.withColumn('purchase_date',to_date(col('order_purchase_timestamp')))\
                             .withColumn('purchase_year', year(col('order_purchase_timestamp')))\
                             .withColumn('purchase_moth',month(col('order_purchase_timestamp')))\
                             .withColumn('purchase_day',dayofmonth(col('order_purchase_timestamp')))

# COMMAND ----------

fact_sales_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Business KPI Transformations
# MAGIC
# MAGIC 🏗 Flow Diagram

# COMMAND ----------

# MAGIC %md
# MAGIC          Analytics Ready fact_sales
# MAGIC                        │
# MAGIC                        ▼
# MAGIC           Calculate Shipping Cost %
# MAGIC                        │
# MAGIC                        ▼
# MAGIC           Categorize Order Value
# MAGIC                        │
# MAGIC                        ▼
# MAGIC          Identify High Value Orders
# MAGIC                        │
# MAGIC                        ▼
# MAGIC          Create Delivery Performance
# MAGIC                        │
# MAGIC                        ▼
# MAGIC           Gold fact_sales Table

# COMMAND ----------

# MAGIC %md
# MAGIC ### KPI 1 – Shipping Cost Percentage

# COMMAND ----------

fact_sales_df = fact_sales_df.withColumn('shipping_cost_percentage', \
                              when(col('price')>0 , round((col('freight_value')/col('price'))*100 ,2))\
                              .otherwise(0) 
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### KPI 2 – Order Value Category

# COMMAND ----------

fact_sales_df = fact_sales_df.withColumn('order_value_category',
                                        when(col('total_amount') < 100 , 'Low')
                                        .when(col('total_amount') <= 500 , 'Medium')
                                        .otherwise('High')
                                        )

# COMMAND ----------

# MAGIC %md
# MAGIC ### KPI 3 – High Value Order Flag

# COMMAND ----------

fact_sales_df = fact_sales_df.withColumn(
    "is_high_value_order" , when(col('total_amount')> 500 , 'Yes').otherwise('No') )

# COMMAND ----------

# MAGIC %md
# MAGIC ### KPI 4 – Delivery Performance

# COMMAND ----------

fact_sales_df = fact_sales_df.withColumn(
    "delivery_performance", 
    when(col('delivery_status')=='Late', 'Delayed')
    .otherwise('On Schedule') )

# COMMAND ----------

# %md
# FINAL FLOW

# Joined Fact Table
#         │
#         ▼
# Select Business Columns
#         │
#         ▼
# Create Date Columns
#         │
#         ▼
# Shipping Cost %
#         │
#         ▼
# Order Value Category
#         │
#         ▼
# High Value Order Flag
#         │
#         ▼
# Delivery Performance
#         │
#         ▼
# Gold fact_sales

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write Gold Delta Table
# MAGIC

# COMMAND ----------

fact_sales_df.write\
              .format('Delta')\
              .mode('overwrite')\
              .saveAsTable(TARGET_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ### SQL Validation

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM retail_catalog.gold.fact_sales
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ### High Value orders

# COMMAND ----------

# MAGIC %sql
# MAGIC select is_high_value_order ,
# MAGIC    count(*) as total_orders
# MAGIC  from retail_catalog.gold.fact_sales
# MAGIC  group by is_high_value_order
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Order Value Distribution

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     order_value_category,
# MAGIC     COUNT(*) AS total_orders
# MAGIC FROM retail_catalog.gold.fact_sales
# MAGIC GROUP BY order_value_category;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Delivery Performance

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     delivery_performance,
# MAGIC     COUNT(*) AS total_orders
# MAGIC FROM retail_catalog.gold.fact_sales
# MAGIC GROUP BY delivery_performance;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Sales by Customer State

# COMMAND ----------

# MAGIC %sql
# MAGIC select customer_state ,
# MAGIC        ROUND(sum(total_amount),2) as total_sales
# MAGIC
# MAGIC from retail_catalog.gold.fact_sales
# MAGIC group by customer_state
# MAGIC order by total_sales desc

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📊 Final Gold Notebook Flow

# COMMAND ----------

# %md
#              Read Silver Tables
#                     │
#                     ▼
#              Join All Tables
#                     │
#                     ▼
#         Select Business Columns
#                     │
#                     ▼
#        Create Reporting Columns
#                     │
#                     ▼
#        Create Business KPIs
#                     │
#                     ▼
#         Write Gold Delta Table
#                     │
#                     ▼
#           SQL Data Validation
#                     │
#                     ▼
#         Analytics Ready Dataset