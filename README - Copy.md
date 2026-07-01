# 🛒 Retail Orders Analytics Pipeline — GCP

> An end-to-end batch data pipeline on Google Cloud Platform that ingests raw Kaggle retail data, transforms it through Medallion Architecture layers using BigQuery SQL, and delivers business insights via a Looker Studio dashboard.

---

## 📐 Architecture

```
Kaggle CSV (orders.csv, ~10K rows)
            │
            ▼
  ┌─────────────────────┐
  │  GCS — Bronze Layer │  ← Raw CSV stored as-is (source of truth)
  └─────────────────────┘
            │
            ▼
  ┌──────────────────────────┐
  │  BigQuery — Silver Layer │  ← Cleaned, typed, standardized (SQL)
  └──────────────────────────┘
            │
            ▼
  ┌────────────────────────┐
  │  BigQuery — Gold Layer │  ← 3 aggregated business tables
  └────────────────────────┘
            │
            ▼
  ┌───────────────────────┐
  │  Looker Studio        │  ← Dashboard connected to Gold tables
  └───────────────────────┘

  Cloud Composer (Airflow) orchestrates all layers via a scheduled DAG
```

---

## 🛠️ Tech Stack

| Service | Purpose |
|---|---|
| **Google Cloud Storage (GCS)** | Bronze layer — raw CSV file storage |
| **BigQuery** | Silver & Gold SQL transformations + data warehouse |
| **Cloud Composer (Airflow)** | Pipeline orchestration via scheduled DAG |
| **Looker Studio** | Business intelligence dashboard |
| **Cloud SDK** (gcloud / bq / gsutil) | CLI setup and deployment |
| **Python** | DAG scripting (Airflow operators) |

---

## 📦 Dataset

| Field | Detail |
|---|---|
| **Source** | [Kaggle — Retail Orders](https://www.kaggle.com/datasets/ankitbansal06/retail-orders) |
| **File** | `orders.csv` |
| **Size** | ~10,000 rows, 12 columns |
| **Key Columns** | `order_id`, `order_date`, `region`, `category`, `sub_category`, `sale_price`, `quantity`, `discount`, `profit` |

---

## 🏛️ Medallion Architecture

### 🥉 Bronze Layer — Raw Storage (GCS)
- Raw `orders.csv` uploaded to GCS bucket as-is
- Never modified — acts as the immutable source of truth
- Path: `gs://retail-orders-pipeline-raw/bronze/orders.csv`

---

### 🥈 Silver Layer — Cleaned Table (BigQuery)

Transformations applied in `sql/silver_orders.sql`:

| Transformation | Why |
|---|---|
| `PARSE_DATE('%Y-%m-%d', order_date)` | Converts string to proper `DATE` type |
| `UPPER(TRIM(ship_mode))` | Normalizes casing and removes extra spaces |
| `CAST(sale_price AS FLOAT64)` | Ensures numeric operations work correctly |
| `NULLIF(sale_price, 0)` | Prevents divide-by-zero errors |
| `profit_margin_pct` (derived column) | New column: profit as % of sale price — not in raw data |
| `WHERE sale_price > 0` | Data quality filter — removes invalid/test records |

---

### 🥇 Gold Layer — Business Tables (BigQuery)

Three aggregated tables built for analytics:

#### Table 1: `gold_monthly_revenue`
- Monthly revenue and profit trend by region
- SQL: `GROUP BY`, `SUM`, `FORMAT_DATE`, `COUNT DISTINCT`

#### Table 2: `gold_subcategory_perf`
- Sub-category performance ranked within each product category
- SQL: `RANK() OVER (PARTITION BY category ORDER BY SUM(profit) DESC)`

#### Table 3: `gold_region_segment`
- Top customer segments by revenue within each region
- SQL: **CTE** (`WITH base AS ...`) + `RANK() OVER (PARTITION BY region)` + `WHERE segment_rank <= 3`

---

## 🔁 Orchestration — Cloud Composer (Airflow)

DAG file: `dags/retail_pipeline_dag.py`

**Task Order:**
```
load_raw_orders  ──▶  transform_silver  ──▶  gold_monthly_revenue
```

| Task | Operator | Description |
|---|---|---|
| `load_raw_orders` | `GCSToBigQueryOperator` | Loads CSV from GCS into `raw_orders` table |
| `transform_silver` | `BigQueryInsertJobOperator` | Runs Silver SQL transformation |
| `gold_monthly_revenue` | `BigQueryInsertJobOperator` | Runs Gold aggregation SQL |

- **Schedule:** `@monthly`
- **Environment:** Cloud Composer 2

---

## 🧠 SQL Techniques Used

| Technique | Where Applied |
|---|---|
| `PARSE_DATE`, `CAST`, `ROUND` | Silver — type casting and cleaning |
| `NULLIF` | Silver — divide-by-zero protection |
| Derived columns | Silver — `profit_margin_pct` |
| `GROUP BY` + aggregate functions | Gold Table 1 — monthly revenue |
| `RANK() OVER (PARTITION BY ...)` | Gold Tables 2 & 3 — ranking within groups |
| **CTE** (`WITH` clause) | Gold Table 3 — multi-step aggregation |
| `WHERE` on window function result | Gold Table 3 — filter top 3 per region |

---

## 📁 Repository Structure

```
retail-orders-pipeline/
│
├── sql/
│   ├── silver_orders.sql          # Silver layer cleaning SQL
│   ├── gold_monthly_revenue.sql   # Gold Table 1 — revenue by region
│   ├── gold_subcategory_perf.sql  # Gold Table 2 — sub-category ranking
│   └── gold_region_segment.sql    # Gold Table 3 — regional segment CTE
│
├── dags/
│   └── retail_pipeline_dag.py     # Airflow DAG — full pipeline orchestration
│
├── data/
│   └── orders.csv                 # Sample dataset (Kaggle)
│
└── README.md
```

---

## 🚀 How to Run

1. **Clone the repo**
   ```bash
   git clone https://github.com/YOUR_USERNAME/retail-orders-pipeline.git
   ```

2. **Set up GCP project** — enable BigQuery, GCS, Composer, and Resource Manager APIs

3. **Create GCS bucket and upload raw CSV**
   ```bash
   gsutil mb -p YOUR_PROJECT_ID -l asia-south1 gs://retail-orders-pipeline-raw
   gsutil cp data/orders.csv gs://retail-orders-pipeline-raw/bronze/orders.csv
   ```

4. **Load raw table into BigQuery**
   ```bash
   bq load --source_format=CSV --skip_leading_rows=1 --autodetect \
     YOUR_PROJECT_ID:retail.raw_orders \
     gs://retail-orders-pipeline-raw/bronze/orders.csv
   ```

5. **Run SQL scripts** in BigQuery Console in order:
   - `sql/silver_orders.sql`
   - `sql/gold_monthly_revenue.sql`
   - `sql/gold_subcategory_perf.sql`
   - `sql/gold_region_segment.sql`

6. **Deploy DAG** — upload `dags/retail_pipeline_dag.py` to your Cloud Composer DAGs bucket

7. **Connect Looker Studio** — link to Gold layer tables for dashboard

---

## 👤 Author

**P. Manikanta Yadav**
GCP Data Engineer | Hyderabad, India
[LinkedIn](https://linkedin.com/in/YOUR_PROFILE) · [GitHub](https://github.com/YOUR_USERNAME)
