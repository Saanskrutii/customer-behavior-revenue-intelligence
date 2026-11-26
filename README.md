# Customer Behavior & Revenue Intelligence System

## 📊 Overview
This project analyzes customer transaction data to understand purchasing behavior, identify high-value customers, and generate business insights using data analytics and visualization.

---

## 🎯 Objectives
- Analyze revenue trends over time
- Identify top customers and city-wise performance
- Segment customers using K-Means clustering
- Evaluate the impact of discounts on revenue

---

## 🛠️ Tech Stack
- Python (Pandas, NumPy)
- Jupyter Notebook
- Tableau Desktop

---

## 📁 Project Files
- `data_cleaning.ipynb` – Data preprocessing and cleaning  
- `customer_revenue_analysis_and_segmentation.ipynb` – Analysis and clustering  
- `final_transactions.csv` – Processed dataset  
- `final_transactions_with_cluster.csv` – Dataset with cluster labels  
- `dashboard.png` – Tableau dashboard preview  
- Tableau file – Dashboard implementation  

---

## 📊 Dashboard Features
- Total Revenue, Transactions, Avg Order Value, Engagement Rate (KPIs)
- Monthly Revenue Trend
- Revenue by City
- Customer Segmentation (K-Means)
- Top Customers Analysis
- Discount Impact Analysis

---

## 📈 Key Insights
- A small group of customers contributes the majority of revenue
- Revenue varies significantly across cities
- Discounts do not always lead to higher revenue
- Customer segmentation helps identify high-value and low-value customers

---

## 🔮 Future Scope
- Add predictive models for customer behavior
- Implement customer churn prediction
- Provide personalized recommendations

---

## 📸 Dashboard Preview
![Dashboard](dashboard.png)

---

## 🚀 Databricks & PySpark ETL Pipeline Extension

The project has been extended with a modular **Databricks, PySpark, SQL, and Delta Lake** ETL pipeline under [`databricks_etl/`](databricks_etl/README.md) while keeping all original notebooks, datasets, and the Tableau workbook intact.

### Architecture & Pipeline Stages
1. **Extract (`databricks_etl/src/extract.py`)**: Reads `final_transactions.csv` into PySpark using an explicit `StructType` schema and profiles missing values, duplicates, value ranges, and date bounds (`4,410` rows extracted, `0` nulls, `0` duplicates).
2. **Transform (`databricks_etl/src/transform.py`)**: Standardizes column names, enforces data types, handles missing/duplicate checks, flags `1` zero-amount rounding edge case (`transaction_id=4340`), adds calculated fields (`purchase_month`, `discount_label`, `amount_tier`, `is_high_rating`, `is_zero_amount`), and aggregates customer-level **RFM** (`recency`, `frequency`, `monetary`) metrics (`350` customers).
3. **Load (`databricks_etl/src/load.py`)**: Persists cleaned transactions (`silver_transactions`, `4,410` rows) and customer RFM segments (`gold_customer_rfm`, `350` rows) as **Delta Lake** tables and verifies Delta read-back and transaction log history.
4. **Customer Analytics (`databricks_etl/src/analytics.py`)**: Runs PySpark MLlib `StandardScaler` + `KMeans(k=3, seed=42)` (`silhouette = 0.7463`) and compares against the original scikit-learn segmentation (`95.43%` agreement across 350 customers, `ARI = 0.8841`; High-Value Cluster 1 matches 100%).
5. **SQL & Tableau Export (`databricks_etl/sql/analytics_queries.sql`, `databricks_etl/src/export_tableau.py`)**: Provides Databricks/Spark SQL queries and exports flat CSVs (`tableau_transactions_with_cluster.csv`, `tableau_customer_rfm_segments.csv`, `tableau_monthly_revenue.csv`, `tableau_city_revenue.csv`, `tableau_discount_analysis.csv`) compatible with `customer behavior and revenue intellgience dashboard.twb`.

### Setup & Running
- **Local PySpark + Delta Lake (Tested & Verified):**
  ```bash
  cd databricks_etl
  python3.11 -m venv .venv && source .venv/bin/activate
  pip install -r requirements.txt
  python src/run_pipeline.py --register-sql-tables
  python tests/validate_pipeline.py
  ```
- **Databricks Workspace:** Import [`databricks_etl/notebooks/customer_behavior_etl_databricks.ipynb`](databricks_etl/notebooks/customer_behavior_etl_databricks.ipynb) into Databricks (DBR 14.3+ LTS), configure widget paths if using DBFS/Volumes, and click **Run All**. *(Note: Validation tests were executed locally using PySpark 3.5.3 and Delta Lake 3.2.1; cloud Databricks deployment has not been run yet.)*

### Sample Output & Validation Summary
- **Source / Extracted / Loaded Transactions:** `4,410` rows (`0` dropped, `1` zero-amount row flagged & preserved for KPI parity)
- **Customer RFM Records:** `350` unique customers
- **Tableau KPI Parity:** `4,410` Transactions · `\$295,883.62` Total Revenue · `\$67.09` Avg Order Value · `7.94%` Engagement Rate

See [`databricks_etl/README.md`](databricks_etl/README.md) for the complete architecture diagram, Delta Lake schema table, cluster comparison breakdown, and Tableau connection steps.
