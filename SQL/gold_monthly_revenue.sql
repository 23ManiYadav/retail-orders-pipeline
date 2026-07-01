CREATE OR REPLACE TABLE retail.gold_monthly_revenue AS
SELECT
  FORMAT_DATE('%Y-%m', order_date)           AS year_month,
  region,
 
  -- Total revenue = sale_price x quantity
  SUM(sale_price * quantity)                 AS total_revenue,
 
  -- Total profit
  SUM(profit)                                AS total_profit,
 
  -- Overall profit margin for the month+region
  ROUND(
    SUM(profit) / NULLIF(SUM(sale_price * quantity), 0) * 100,
  2)                                         AS overall_margin_pct,
 
  -- Count unique orders
  COUNT(DISTINCT order_id)                   AS total_orders
 
FROM retail.silver_orders
GROUP BY 1, 2
ORDER BY 1, 2;

