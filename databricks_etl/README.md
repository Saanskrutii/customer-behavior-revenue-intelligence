# Databricks & PySpark ETL Pipeline — Customer Behavior & Revenue Intelligence

This module extends the **Customer Behavior & Revenue Intelligence System** with a modular, production-style **Extract -> Transform -> Load (Delta Lake) -> RFM Analytics -> Tableau CSV Export** pipeline built with **PySpark**, **Spark SQL**, and **Delta Lake**.

All original project files (`raw_data.csv`, `cleaned_data.csv`, `transactions.csv`, `final_transactions.csv`, `final_transactions_with_cluster.csv`, original notebooks, and the Tableau `.twb` workbook) remain completely untouched.

---

## 1. Architecture

```text
final_transactions.csv (4,410 rows)
        │
        ▼  [Extract: src/extract.py]
   Explicit StructType Schema + Data Quality Profiling
        │
        ▼  [Transform: src/transform.py]
   Standardization + Cleaning + Calculated Fields + Customer RFM Aggregation
        │
        ├─────────────────────────────────────────────┐
        ▼  [Load: src/load.py]                        ▼  [Analytics: src/analytics.py]
   Delta Lake: silver_transactions (4,410 rows)  PySpark MLlib StandardScaler + KMeans (k=3)
        │                                             │
        │                                             ▼  [Load: src/load.py]
        │                                        Delta Lake: gold_customer_rfm (350 rows)
        │                                             │
        ├─────────────────────┬───────────────────────┘
        ▼                     ▼
  Spark SQL Queries     Tableau CSV Exports (src/export_tableau.py)
  (sql/analytics_queries.sql)   └─ output/tableau_transactions_with_cluster.csv (exact .twb parity)
                                └─ output/tableau_customer_rfm_segments.csv
                                └─ output/tableau_monthly_revenue.csv
                                └─ output/tableau_city_revenue.csv
                                └─ output/tableau_discount_analysis.csv
```

---

## 2. Folder Structure

```text
databricks_etl/
├── README.md                                      # Module documentation & validation report
├── requirements.txt                               # Local PySpark + Delta Lake dependencies
├── notebooks/
│   └── customer_behavior_etl_databricks.ipynb     # Databricks & local interactive notebook
├── src/
│   ├── __init__.py
│   ├── spark_session.py                           # Auto-detects Databricks Runtime vs. local Delta Lake
│   ├── extract.py                                 # Schema enforcement & data quality profiling
│   ├── transform.py                               # Cleaning, calculated fields & RFM aggregation
│   ├── load.py                                    # Delta Lake writes, read-back & history inspection
│   ├── analytics.py                               # PySpark K-Means (k=3) & comparison with existing model
│   ├── export_tableau.py                          # Flat CSV exports for Tableau Desktop
│   └── run_pipeline.py                            # End-to-end CLI orchestrator
├── sql/
│   └── analytics_queries.sql                      # Executive KPIs, monthly, city, discount & segment SQL
├── tests/
│   └── validate_pipeline.py                       # Automated validation & Tableau parity tests
├── delta_tables/                                  # Generated Delta Lake tables (Silver & Gold)
└── output/                                        # Generated Tableau CSVs & pipeline_summary.json
```

---

## 3. Setup & Execution

### Option A: Run Locally (Tested & Verified)
Requires Java 17 and Python 3.11+.

```bash
cd databricks_etl
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# Run the full ETL pipeline
python src/run_pipeline.py --register-sql-tables

# Run automated validation tests
python tests/validate_pipeline.py
```

### Option B: Run in Databricks Workspace
1. Upload the project repository (or `databricks_etl/` + `final_transactions.csv` + `final_transactions_with_cluster.csv`) into **Databricks Repos** or a **Unity Catalog Volume / DBFS** path.
2. Import `databricks_etl/notebooks/customer_behavior_etl_databricks.ipynb` into your Databricks Workspace.
3. Attach a cluster running **Databricks Runtime 14.3 LTS or 15.4 LTS** (Delta Lake and PySpark MLlib are pre-installed).
4. Update the notebook's Databricks Widget parameters (`source_csv_path`, `existing_cluster_csv`, `delta_base_dir`, `output_dir`) if using DBFS/Volumes, then run **Run All**.

> **Environment Note:** All verification outputs below were executed **locally** using PySpark 3.5.3 + Delta Lake 3.2.1 on OpenJDK 17. Cloud Databricks execution has not been run yet.

---

## 4. Data Transformation & Quality Details

1. **Schema Validation (`extract.py`):** Enforces explicit `StructType` (`transaction_id`, `customer_id`, `amount`, `discount_applied`, `rating`, `membership_type`, `city`, `days_since_last_purchase`, `purchase_date`). Verified `4,410` raw rows = `4,410` typed rows with `0` nulls and `0` duplicates.
2. **Cleaning & Edge-Case Handling (`transform.py`):**
   - Standardizes column names to lowercase `snake_case`, trims strings, and casts numeric/date columns explicitly.
   - Drops rows with null critical keys (`0` dropped) or negative amounts (`0` dropped) and deduplicates on `transaction_id` (`0` dropped).
   - **Zero-amount edge case:** Identified `1` row (`transaction_id=4340`, `customer_id=445`, `amount=0.0`) created by 2-decimal rounding in the original Dirichlet spend split. Flagged via `is_zero_amount = true` and **retained** so downstream KPIs preserve exact parity (`4,410` transactions, `\$295,883.62` revenue, `7.94%` engagement) with the existing Tableau dashboard.
3. **Calculated Fields Added to `silver_transactions`:**
   - `purchase_year`, `purchase_month` (`yyyy-MM`), `purchase_day_of_week`
   - `discount_label` (`Discount Applied` vs. `No Discount`)
   - `amount_tier` (`Low (<50)`, `Medium (50-149.99)`, `High (150+)`)
   - `is_high_rating` (`rating >= 4.5`), `is_zero_amount` (`amount == 0.0`)
4. **Customer RFM Aggregation (`gold_customer_rfm`):**
   - Preserves the original notebook's exact RFM formula using `reference_date = max(purchase_date)` (`2026-04-25`):
     - `recency` = days between `reference_date` and customer's latest `purchase_date`
     - `frequency` = transaction count per `customer_id`
     - `monetary` = sum of `amount` per `customer_id`

---

## 5. Delta Lake Table Structure

| Table / Path | Grain | Rows | Key Columns |
| --- | --- | ---: | --- |
| `silver_transactions` (`delta_tables/silver_transactions`) | 1 row per transaction | 4,410 | `transaction_id`, `customer_id`, `amount`, `discount_applied`, `rating`, `membership_type`, `city`, `days_since_last_purchase`, `purchase_date`, `purchase_month`, `discount_label`, `amount_tier`, `is_high_rating`, `is_zero_amount` |
| `gold_customer_rfm` (`delta_tables/gold_customer_rfm`) | 1 row per customer | 350 | `customer_id`, `recency`, `frequency`, `monetary`, `avg_order_value`, `avg_rating`, `discount_usage_rate`, `first_purchase_date`, `last_purchase_date`, `city`, `membership_type`, `reference_date`, `Cluster`, `segment_name`, `aligned_cluster` |

---

## 6. Segmentation Comparison (PySpark K-Means vs. Existing Model)

Both pipelines use `k = 3`, `seed = 42`, and standardized `[recency, frequency, monetary]` features:

| Segment | PySpark K-Means (`k=3`) | Existing Scikit-Learn (`k=3`) |
| --- | --- | --- |
| **Cluster 1 — High-Value / Loyal** | 117 customers · Avg R: 0.70 · Avg F: 17.62 · Avg M: \$1,311.14 · Rev: \$153,403.86 | 117 customers · Avg R: 0.70 · Avg F: 17.62 · Avg M: \$1,311.14 · Rev: \$153,403.86 |
| **Cluster 0 — Mid-Tier / Regular** | 201 customers · Avg R: 1.19 · Avg F: 10.15 · Avg M: \$620.97 · Rev: \$124,814.51 | 185 customers · Avg R: 0.95 · Avg F: 10.19 · Avg M: \$626.66 · Rev: \$115,931.39 |
| **Cluster 2 — At-Risk / Lower-Spend** | 32 customers · Avg R: 7.63 · Avg F: 9.66 · Avg M: \$552.04 · Rev: \$17,665.25 | 48 customers · Avg R: 6.42 · Avg F: 9.65 · Avg M: \$553.09 · Rev: \$26,548.37 |

- **Agreement:** **334 / 350 customers (95.43%)** match after optimal 1-to-1 cluster ID alignment, with **Adjusted Rand Index = 0.8841** and PySpark **Silhouette Score = 0.7463**.
- **Why 16 boundary customers differ:** PySpark's `StandardScaler` uses sample standard deviation (`ddof=1`) and `KMeans` uses `k-means||` initialization, whereas scikit-learn uses population standard deviation (`ddof=0`) and `k-means++`. Neither model is claimed to be more accurate; the original model and `final_transactions_with_cluster.csv` remain unchanged.

---

## 7. Tableau Integration

`databricks_etl/output/tableau_transactions_with_cluster.csv` preserves the exact 10-column schema expected by `customer behavior and revenue intellgience dashboard.twb`:
`transaction_id`, `customer_id`, `amount`, `discount_applied`, `rating`, `membership_type`, `city`, `days_since_last_purchase`, `purchase_date`, `Cluster`.

In Tableau Desktop, go to **Data Source -> Edit Connection** and point to `databricks_etl/output/tableau_transactions_with_cluster.csv` (or keep `final_transactions_with_cluster.csv` for the original scikit-learn segments). Executive KPIs remain identical (`4,410` transactions, `\$295,883.62` revenue, `\$67.09` AOV, `7.94%` engagement rate).

