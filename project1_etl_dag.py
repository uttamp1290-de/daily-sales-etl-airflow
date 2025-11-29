from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pandas as pd
import os
import glob


default_args = {
    "owner": "uttam",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def extract(**kwargs):
    """
    Extract step:
    - Read the CSV file from the data/ folder
    - Return a list of dicts via XCom
    """
    ti = kwargs["ti"]
    dag_dir = os.path.dirname(__file__)
    data_folder = os.path.join(dag_dir, "data")

    ds = kwargs["ds"]
    date_part = ds.replace("-","_")

    file_name = f"sales_{date_part}.csv"

    data_path = os.path.join(data_folder, file_name)

    if not os.path.exists(data_path):
        raise FileNotFoundError(f"Expected file for this run not found: {data_path}")

    df = pd.read_csv(data_path)
    df["source_file"]=file_name

    ti.xcom_push(key="file_name", value = file_name)

    # Send records to XCom
    return df.to_dict(orient = "records")


def transform(**kwargs):
    """
    Transform step:
    - Read records from XCom
    - Add total_amount = quantity * unit_price
    - Return transformed list of dicts
    """
    ti = kwargs["ti"]
    records = ti.xcom_pull(task_ids="extract_sales")

    good_rows = []
    bad_rows = []

    required_fields = [
        "order_id",
        "order_date",
        "customer_id",
        "product_id",
        "quantity",
        "unit_price",
        "currency",
    ]

    
    for row in records:
        issue = None

        for field in required_fields:
            if row.get(field) in (None, "", " "):
                issue = f"missing_{field}"
                break
        if issue:
            row["dq_issue"] = issue
            bad_rows.append(row)
            continue
        try:
            qty = float(row["quantity"])
            price = float(row["unit_price"])
        except (TypeError, ValueError):
            row["dq_issue"] = "invalid_number_in_qty_or_price"
            bad_rows.append(row)
            continue

        row["quantity"] = qty
        row["unit_price"] = price
        row["total_amount"] = qty * price
        good_rows.append(row)

    ti.xcom_push(key="bad_rows_count", value=len(bad_rows))
    if bad_rows:
        ti.xcom_push(key="bad_rows_sample", value = bad_rows[:5])

    print(f"Total records: {len(records)} | Good: {len(good_rows)} | Bad: {len(bad_rows)}")


    return good_rows


def load_customers(**kwargs):
    ti = kwargs["ti"]
    rows = ti.xcom_pull(task_ids="transform_sales")

    hook = PostgresHook(postgres_conn_id="postgres_sales_db")
    conn = hook.get_conn()
    cursor = conn.cursor()

    for row in rows:
        cust_id = row["customer_id"]

        cursor.execute("""
            INSERT INTO dim_customers (customer_id, customer_id_clean)
            VALUES (%s, %s)
            ON CONFLICT (customer_id)
            DO UPDATE SET 
                customer_id_clean = EXCLUDED.customer_id_clean,
                updated_at = CURRENT_TIMESTAMP;
        """, (cust_id, cust_id))

    conn.commit()
    cursor.close()
    conn.close()


def load_products(**kwargs):
    ti = kwargs["ti"]
    rows = ti.xcom_pull(task_ids="transform_sales")

    hook = PostgresHook(postgres_conn_id="postgres_sales_db")
    conn = hook.get_conn()
    cursor = conn.cursor()

    for row in rows:
        prod_id = row["product_id"]

        cursor.execute("""
            INSERT INTO dim_products (product_id, product_id_clean)
            VALUES (%s, %s)
            ON CONFLICT (product_id)
            DO UPDATE SET 
                product_id_clean = EXCLUDED.product_id_clean,
                updated_at = CURRENT_TIMESTAMP;
        """, (prod_id, prod_id))

    conn.commit()
    cursor.close()
    conn.close()


def load(**kwargs):
    """
    Load step:
    - Read transformed records from XCom
    - Look up customer_key & product_key from dimensions
    - Insert into fact_daily_sales
    """
    ti = kwargs["ti"]
    rows = ti.xcom_pull(task_ids="transform_sales")
    bad_count = ti.xcom_pull(task_ids="transform_sales", key="bad_rows_count")

    print(f"Rows to load: {len(rows)} | Bad rows skipped in transform: {bad_count}")

    if not rows:
        print("No rows to load into fact_daily_sales.")
        return

    hook = PostgresHook(postgres_conn_id="postgres_sales_db")
    conn = hook.get_conn()
    cursor = conn.cursor()

    # SQL to fetch dimension keys
    customer_key_sql = "SELECT customer_key FROM dim_customers WHERE customer_id = %s"
    product_key_sql = "SELECT product_key FROM dim_products WHERE product_id = %s"

    insert_sql = """
        INSERT INTO fact_daily_sales
        (order_id, order_date, customer_id, product_id,
         quantity, unit_price, total_amount, currency,
         customer_key, product_key)
        VALUES (%s, %s, %s, %s,
                %s, %s, %s, %s,
                %s, %s)
    """

    skipped_no_dim = 0

    for row in rows:
        cust_id = row["customer_id"]
        prod_id = row["product_id"]

        # Look up customer_key
        cursor.execute(customer_key_sql, (cust_id,))
        cust_res = cursor.fetchone()
        # Look up product_key
        cursor.execute(product_key_sql, (prod_id,))
        prod_res = cursor.fetchone()

        if not cust_res or not prod_res:
            # Dimension missing -> skip this fact row
            skipped_no_dim += 1
            print(f"Skipping row {row['order_id']} due to missing dim: "
                  f"cust_key={cust_res}, prod_key={prod_res}")
            continue

        customer_key = cust_res[0]
        product_key = prod_res[0]

        cursor.execute(
            insert_sql,
            (
                row["order_id"],
                row["order_date"],
                row["customer_id"],
                row["product_id"],
                row["quantity"],
                row["unit_price"],
                row["total_amount"],
                row["currency"],
                customer_key,
                product_key,
            ),
        )

    conn.commit()
    cursor.close()
    conn.close()

    print(f"Fact load complete. Skipped due to missing dims: {skipped_no_dim}")

with DAG(
    dag_id="project1_daily_sales_etl",
    default_args=default_args,
    description="Project 1: Daily Sales ETL pipeline",
    start_date=datetime(2025, 11, 28),
    schedule="@daily",
    catchup=False,
    tags=["project1", "etl", "sales"],
) as dag:

    extract_task = PythonOperator(
        task_id="extract_sales",
        python_callable=extract,
    )

    transform_task = PythonOperator(
        task_id="transform_sales",
        python_callable=transform,
    )

    load_customers_task = PythonOperator(
        task_id="load_customers",
        python_callable=load_customers,
    )

    load_products_task = PythonOperator(
        task_id="load_products",
        python_callable=load_products,
    )


    load_task = PythonOperator(
        task_id="load_sales",
        python_callable=load,
    )

    extract_task >> transform_task >> load_customers_task >> load_products_task >> load_task
