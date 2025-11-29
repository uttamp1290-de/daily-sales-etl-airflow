# Project 1 – Daily Sales ETL with Apache Airflow & PostgreSQL

End-to-end ETL pipeline that ingests daily sales files, applies data quality checks,
loads a dimensional data model (star schema), and populates a fact table with
surrogate keys – orchestrated using Apache Airflow.

---

## 1. Project Overview

**Goal:**  
Automate the flow of daily sales data from CSV files into a PostgreSQL
data warehouse model that is ready for reporting and analytics.

**Key Features**

- Orchestrated with **Apache Airflow** (DAG, tasks, scheduling)
- **Dynamic file handling** based on Airflow logical date (`ds`)
- **Data Quality (DQ) checks** in the transform step
- **Dimensional modeling**:
  - `dim_customers`
  - `dim_products`
  - `fact_daily_sales`
- **Surrogate keys** (`customer_key`, `product_key`) in the fact table
- Built and run on **Ubuntu (WSL)** with PostgreSQL

---

## 2. Architecture

**High-level flow:**

1. **Source** – Daily CSV files dropped into `dags/project1_etl/data/`  
   Example: `sales_2025_11_28.csv`, `sales_2025_11_29.csv`

2. **Airflow DAG** – `project1_daily_sales_etl`
   - `extract_sales`
   - `transform_sales`
   - `load_customers`
   - `load_products`
   - `load_sales`

3. **Target** – PostgreSQL database `sales_db`  
   - `dim_customers`
   - `dim_products`
   - `fact_daily_sales`

---

## 3. Data Model (Star Schema)

### 3.1 Dimension: `dim_customers`

```sql
CREATE TABLE dim_customers (
    customer_key SERIAL PRIMARY KEY,
    customer_id VARCHAR(50) UNIQUE NOT NULL,
    customer_id_clean VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
