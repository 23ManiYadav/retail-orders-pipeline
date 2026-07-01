CREATE OR REPLACE TABLE retail.gold_region_segment AS
 
-- Step 1: CTE aggregates revenue and profit by region + segment
WITH base AS (
  SELECT
    region,
    segment,
    COUNT(DISTINCT order_id)                 AS order_count,
    SUM(sale_price * quantity)               AS revenue,
    SUM(profit)                              AS profit
  FROM retail.silver_orders
  GROUP BY 1, 2
),
 
-- Step 2: Rank segments within each region by revenue
ranked AS (
  SELECT *,
    RANK() OVER (
      PARTITION BY region
      ORDER BY revenue DESC
    ) AS segment_rank
  FROM base
)
 
-- Step 3: Final output — keep only top 3 segments per region
SELECT * FROM ranked
WHERE segment_rank <= 3;
