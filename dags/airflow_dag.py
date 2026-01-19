from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from datetime import datetime, timedelta

# 1. Define Default Arguments
default_args = {
    'owner': 'parallels',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 1), # Adjust to your project start
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# 2. Define the DAG
with DAG(
    'retail_etl_pipeline',
    default_args=default_args,
    description='Automates Spark ETL and SQL Star Schema Population',
    schedule_interval='@daily', 
    catchup=False,
    template_searchpath=['/home/parallels/Desktop/Data Engineering - Final Project/sql/'] # Path to your SQL files
) as dag:

    # TASK 1: Run Spark Script (Staging & dim_country)
    # This loads the CSV into retail_sales and populates dim_country via the try-except logic we built
    t1_run_spark = BashOperator(
        task_id='run_spark_etl',
        bash_command='python3 "/home/parallels/Desktop/Data Engineering - Final Project/spark_etl_to_psql.py"'
    )

    # TASK 2: Populate Dimensions (Using your ROW_NUMBER logic)
    # Note: We added ON CONFLICT DO NOTHING to make it "idempotent" (rerunnable)
    t2_populate_dimensions = PostgresOperator(
        task_id='populate_dimensions',
        postgres_conn_id='postgres_retail', # Must match the Conn ID in Airflow UI
        sql="""
            INSERT INTO dim_customer(customer_id, country)
            SELECT customer_id::VARCHAR, country
            FROM (
                SELECT customer_id, country,
                       ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY customer_id) AS rn
                FROM retail_sales
                WHERE customer_id IS NOT NULL
            ) AS t
            WHERE rn = 1 AND country IN (SELECT country FROM dim_country)
            ON CONFLICT (customer_id) DO NOTHING;

            INSERT INTO dim_product(stock_code, description, price)
            SELECT stock_code, description, price
            FROM (
                SELECT stock_code, description, price,
                    ROW_NUMBER() OVER (PARTITION BY stock_code ORDER BY invoice_date DESC) AS rn
                FROM retail_sales WHERE stock_code IS NOT NULL
            ) t
            WHERE rn = 1
            ON CONFLICT (stock_code) DO NOTHING;

            INSERT INTO dim_date (date_id, year, month, day, day_of_week)
            SELECT date_id, year, month, day, day_of_week
            FROM (
                SELECT DATE(invoice_date) AS date_id,
                    EXTRACT(YEAR FROM invoice_date) AS year,
                    EXTRACT(MONTH FROM invoice_date) AS month,
                    EXTRACT(DAY FROM invoice_date) AS day,
                    TO_CHAR(invoice_date, 'Day') AS day_of_week,
                    ROW_NUMBER() OVER (PARTITION BY DATE(invoice_date) ORDER BY invoice_date) AS rn
                FROM retail_sales
            ) t
            WHERE rn = 1
            ON CONFLICT (date_id) DO NOTHING;
        """
    )

    # TASK 3: Populate Fact Table
    t3_populate_fact = PostgresOperator(
        task_id='populate_fact',
        postgres_conn_id='postgres_retail',
        sql="""
            INSERT INTO fact_sales(invoice, customer_id, stock_code, date_id, quantity, price)
            SELECT
                r.invoice,
                r.customer_id::VARCHAR,
                r.stock_code,
                DATE(r.invoice_date),
                r.quantity,
                r.price
            FROM retail_sales r
            JOIN dim_customer c ON r.customer_id::VARCHAR = c.customer_id
            JOIN dim_product p ON r.stock_code = p.stock_code
            -- Avoid inserting exact duplicates if the DAG runs twice
            WHERE NOT EXISTS (
                SELECT 1 FROM fact_sales f 
                WHERE f.invoice = r.invoice AND f.stock_code = r.stock_code
            );
        """
    )

    # 3. Set dependencies (The Flow)
    t1_run_spark >> t2_populate_dimensions >> t3_populate_fact