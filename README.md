# 🛒 Retail Lakehouse using Azure Databricks (Medallion Architecture)

## 📌 Project Overview

This project demonstrates an end-to-end **Retail Lakehouse** implementation using **Azure Databricks Community Edition**, following the **Medallion Architecture (Bronze → Silver → Gold)**.

The project simulates a real-world retail analytics platform by ingesting raw retail datasets, applying data quality transformations, building curated business-ready datasets, and performing analytical reporting using SQL.

The implementation showcases practical Data Engineering concepts including:

- PySpark ETL Pipelines
- Unity Catalog
- Unity Catalog Volumes
- Delta Lake
- Spark SQL
- SQL Warehouse
- Data Quality Validation
- Business KPI Development
- Advanced SQL Window Functions

---

# 🏗️ Architecture

```
                    Olist Retail Dataset
                             │
                             ▼
                 Unity Catalog Volume (CSV)
                             │
                             ▼
                  Bronze Layer (Raw Delta)
                             │
                             ▼
           Silver Layer (Cleaned & Validated)
                             │
                             ▼
          Gold Layer (Business Fact Table)
                             │
                             ▼
                    SQL Warehouse
                             │
                             ▼
                  Business Analytics
```

---

# 🛠️ Technology Stack

| Technology | Purpose |
|------------|---------|
| Azure Databricks Community Edition | Data Engineering Platform |
| PySpark | ETL & Data Processing |
| Spark SQL | SQL Analytics |
| Unity Catalog | Data Governance |
| Unity Catalog Volumes | Raw File Storage |
| Delta Lake | Storage Format |
| SQL Warehouse | Analytics Queries |
| GitHub | Version Control |

---

# 📂 Dataset

Dataset Used:

**Brazilian E-Commerce Public Dataset by Olist**

Dataset contains:

- Customers
- Orders
- Order Items
- Products

The dataset simulates a real-world e-commerce platform and is ideal for learning modern data engineering concepts.

---

# 📁 Project Structure

```
Retail-Lakehouse-Databricks
│
├── README.md
│
├── notebooks
│   │
│   ├── bronze
│   │      01_bronze_customers
│   │      02_bronze_products
│   │      03_bronze_orders
│   │      04_bronze_order_items
│   │
│   ├── silver
│   │      01_silver_customers
│   │      02_silver_products
│   │      03_silver_orders
│   │      04_silver_order_items
│   │
│   └── gold
│          01_gold_fact_sales
│          02_gold_analytics
│          03_gold_window_functions
│
├── sql
│      validation_queries.sql
│      business_queries.sql
│      window_functions.sql
│
├── docs
│      architecture.png
│      screenshots
│
└── images
```

---

# 🧱 Unity Catalog Structure

```
Workspace

RetailLakehouse

│

retail_catalog

├── bronze

├── silver

├── gold

└── Volumes

      raw_data
```

---

# 🥉 Bronze Layer

## Objective

The Bronze layer stores raw source data exactly as received from the source files.

### Activities Performed

- Read CSV files from Unity Catalog Volume
- Applied Explicit Schema
- Added Audit Columns
- Stored data as Delta Tables

### Audit Columns Added

- ingestion_timestamp
- source_file
- load_date

### Bronze Tables

- customers
- products
- orders
- order_items

---

# 🥈 Silver Layer

## Objective

The Silver layer performs data cleansing, validation and standardization.

---

## Customers Transformations

- Duplicate Removal
- Null Validation
- Trim Customer City
- Trim Customer State
- Standardize City Names
- Convert State to Upper Case

---

## Products Transformations

- Duplicate Removal
- Null Validation
- Product Category Formatting
- Replace "_" with spaces
- Standardize Category Names

---

## Orders Transformations

- Delivery Delay Calculation
- Approval Days Calculation
- Delivery Status Classification
- Data Validation

---

## Order Items Transformations

- Duplicate Removal
- Primary Key Validation
- Negative Price Validation
- Negative Freight Validation
- Created Total Amount
- Rounded Monetary Columns

---

# 🥇 Gold Layer

## Objective

Create an Analytics Ready Fact Table.

---

## Fact Table

```
fact_sales
```

---

## Data Model

```
Customers
      │
      │
Orders
      │
      │
Order Items
      │
      │
Products
      │
      ▼
fact_sales
```

---

# 📊 Business KPIs

The following business KPIs were developed.

### Shipping Cost Percentage

```
(Freight Value / Price) * 100
```

---

### Order Value Category

- Low
- Medium
- High

---

### High Value Order

- Yes
- No

---

### Delivery Performance

- On Schedule
- Delayed

---

### Purchase Date

Derived Columns

- Purchase Date
- Purchase Year
- Purchase Month
- Purchase Day

---

# 📈 SQL Analytics

The project includes business analytical queries such as:

- Total Sales
- Total Orders
- Average Order Value
- Top Customers
- Sales by State
- Sales by City
- Monthly Sales Trend
- Top Product Categories
- Delivery Analysis
- Shipping Analysis
- Executive Dashboard

---

# 📊 Advanced SQL Window Functions

The project demonstrates advanced SQL concepts including:

- ROW_NUMBER()
- RANK()
- DENSE_RANK()
- LAG()
- LEAD()
- FIRST_VALUE()
- LAST_VALUE()
- NTILE()
- Running Totals
- Moving Average

---

# 📋 Sample Business Questions Solved

✔ Which states generate the highest revenue?

✔ Which customers contribute the most sales?

✔ Which product categories perform best?

✔ What percentage of orders are delayed?

✔ What is the monthly sales trend?

✔ Which customers place high-value orders?

✔ What is the average shipping cost percentage?

✔ Which products have the highest sales?

---

# ✅ Data Quality Checks

Implemented validations include:

- Null Validation
- Duplicate Validation
- Primary Key Validation
- Negative Price Validation
- Negative Freight Validation
- Monetary Standardization
- Data Profiling
- SQL Validation

---

# 📸 Project Screenshots

Add screenshots for:

- Workspace Structure
- Unity Catalog
- Volumes
- Bronze Tables
- Silver Tables
- Gold Tables
- SQL Warehouse
- Query Results
- Window Function Outputs

---

# 🚀 How to Run the Project

### Step 1

Create a Unity Catalog.

---

### Step 2

Create Schemas

- bronze
- silver
- gold

---

### Step 3

Create Volume

```
raw_data
```

---

### Step 4

Upload Dataset Files

- customers.csv
- products.csv
- orders.csv
- order_items.csv

---

### Step 5

Execute Bronze notebooks.

---

### Step 6

Execute Silver notebooks.

---

### Step 7

Execute Gold notebook.

---

### Step 8

Run SQL Analytics notebook.

---

### Step 9

Run Window Function notebook.

---

# 💡 Skills Demonstrated

- Azure Databricks
- Unity Catalog
- Unity Catalog Volumes
- PySpark
- Spark SQL
- Delta Lake
- ETL Pipeline Development
- Medallion Architecture
- Data Cleansing
- Data Validation
- Data Modelling
- Business KPI Development
- SQL Analytics
- Window Functions

---

# 🔮 Future Enhancements

Potential improvements include:

- Incremental Data Loading
- Delta MERGE
- Change Data Capture (CDC)
- Slowly Changing Dimensions (SCD Type 2)
- Metadata-Driven Pipelines
- Databricks Workflows
- Logging Framework
- Error Handling Framework
- Data Quality Framework
- Power BI Dashboard Integration

---

# 👨‍💻 Author

**Ram**

Data Engineer

### Skills

- PySpark
- SQL
- Azure Databricks
- Azure Data Factory
- Delta Lake
- Unity Catalog
- Spark SQL
- ETL Pipelines

---

# ⭐ If you found this project useful, consider giving it a Star!
