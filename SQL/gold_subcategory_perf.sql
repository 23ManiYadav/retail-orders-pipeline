CREATE OR REPLACE TABLE retail.gold_subcategory_perf AS
SELECT
  category,
  sub_category,
  SUM(sale_price * quantity)                 AS revenue,
  SUM(profit)                                AS profit,
  SUM(discount_amount)                       AS total_discount_given,
  ROUND(AVG(profit_margin_pct), 2)           AS avg_margin_pct,
 
  -- WINDOW FUNCTION: Rank sub-categories within their category
  -- PARTITION BY resets the rank counter for each category
  -- ORDER BY profit DESC = highest profit gets rank 1
  RANK() OVER (
    PARTITION BY category
    ORDER BY SUM(profit) DESC
  )                                          AS profit_rank_in_category
 
FROM retail.silver_orders
GROUP BY 1, 2;
