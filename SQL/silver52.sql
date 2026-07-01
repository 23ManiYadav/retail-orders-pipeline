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