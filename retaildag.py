from airflow import DAG
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from datetime import datetime
 
PROJECT_ID = 'manigcp49'   # <-- Replace with your project ID
DATASET    = 'retail'
BUCKET     = 'retail-orders-pipeline-raw'
 
 
# SQL for Silver transformation
SILVER_SQL = '''
CREATE OR REPLACE TABLE retail.silver_orders AS
SELECT
  `Order Id`                                                AS order_id,

  CAST(`Order Date` AS DATE) AS order_date,

  UPPER(TRIM(`Ship Mode`))                                  AS ship_mode,
  UPPER(TRIM(`Segment`))                                    AS segment,
  UPPER(TRIM(`Region`))                                     AS region,
  UPPER(TRIM(`Category`))                                   AS category,
  UPPER(TRIM(`Sub Category`))                               AS sub_category,

  CAST(`Quantity` AS INT64)                                 AS quantity,
  CAST(`cost price` AS INT64)                               AS cost_price,
  CAST(`List Price` AS INT64)                               AS list_price,
  CAST(`Discount Percent` AS INT64)                         AS discount_percent,

  -- Derive: sale_price = list_price after discount
  ROUND(CAST(`List Price` AS FLOAT64)
        * (1 - CAST(`Discount Percent` AS FLOAT64) / 100), 2) AS sale_price,

  -- Derive: discount_amount
  ROUND(CAST(`List Price` AS FLOAT64)
        * (CAST(`Discount Percent` AS FLOAT64) / 100), 2)     AS discount_amount,

  -- Derive: profit = sale_price - cost_price
  ROUND(
    (CAST(`List Price` AS FLOAT64) * (1 - CAST(`Discount Percent` AS FLOAT64) / 100))
    - CAST(`cost price` AS FLOAT64),
  2)                                                          AS profit,

  -- Derive: profit_margin_pct
  ROUND(
    SAFE_DIVIDE(
      (CAST(`List Price` AS FLOAT64) * (1 - CAST(`Discount Percent` AS FLOAT64) / 100))
      - CAST(`cost price` AS FLOAT64),
      CAST(`List Price` AS FLOAT64) * (1 - CAST(`Discount Percent` AS FLOAT64) / 100)
    ) * 100,
  2)                                                          AS profit_margin_pct

FROM retail.raw_orders

WHERE `Order Id` IS NOT NULL
  AND `Discount Percent` < 100;
'''
 
# SQL for Gold Table 1
GOLD_REVENUE_SQL = '''
CREATE OR REPLACE TABLE retail.gold_monthly_revenue AS
SELECT
  FORMAT_DATE('%Y-%m', order_date) AS year_month,
  region,
  SUM(sale_price * quantity) AS total_revenue,
  SUM(profit) AS total_profit,
  ROUND(SUM(profit) / NULLIF(SUM(sale_price * quantity), 0) * 100, 2) AS overall_margin_pct,
  COUNT(DISTINCT order_id) AS total_orders
FROM retail.silver_orders GROUP BY 1, 2 ORDER BY 1, 2
'''
 
with DAG(
    dag_id='retail_orders_pipeline',
    start_date=datetime(2026, 7, 1),
    schedule_interval='@monthly',
    catchup=False,
    tags=['retail', 'bigquery', 'gcs']
) as dag:
 
    # Task 1: Load raw CSV from GCS into BigQuery
    load_raw = GCSToBigQueryOperator(
        task_id='load_raw_orders',
        bucket=BUCKET,
        source_objects=['bronze/orders.csv'],
        destination_project_dataset_table=f'{manigcp49}.{retai}.raw_orders',
        write_disposition='WRITE_TRUNCATE',
        skip_leading_rows=1,
        autodetect=True,
    )
 
    # Task 2: Silver transformation
    silver = BigQueryInsertJobOperator(
        task_id='transform_silver',
        configuration={'query': {'query': SILVER_SQL, 'useLegacySql': False}}
    )
 
    # Task 3: Gold - monthly revenue
    gold_revenue = BigQueryInsertJobOperator(
        task_id='gold_monthly_revenue',
        configuration={'query': {'query': GOLD_REVENUE_SQL, 'useLegacySql': False}}
    )
 
    # Define task order: raw → silver → gold
    load_raw >> silver >> gold_revenue
