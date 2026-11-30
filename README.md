# Customer Behaviour & Revenue Intelligence System

An end-to-end customer analytics and data engineering project that transforms transaction data into actionable business insights using Python, PySpark, Delta Lake, machine learning, SQL and Tableau.

## Project Overview

This project analyses customer purchasing behaviour, revenue trends and customer segments using transaction-level data. It combines a modular PySpark ETL pipeline, Delta Lake storage, RFM analysis, K-Means customer segmentation and Tableau-compatible analytical exports.

The pipeline was executed in **Databricks Free Edition** using Databricks-managed serverless compute. Silver and Gold datasets were persisted as Unity Catalog managed Delta tables, queried with Spark SQL, and exported to a Unity Catalog Volume for downstream Tableau use.

## Key Highlights

- Processed **4,410 transaction records** across **350 unique customers**.
- Built and executed an end-to-end ETL pipeline using **PySpark and Delta Lake** in Databricks.
- Implemented explicit schema validation, data quality profiling, feature engineering and customer-level RFM aggregation.
- Persisted **Silver (4,410 rows)** and **Gold (350 rows)** as Unity Catalog Delta tables.
- Applied **PySpark MLlib K-Means** to segment customers into three groups.
- Achieved a **0.7463 silhouette score** for customer clustering.
- Obtained **95.43% cluster agreement** with the existing Scikit-learn implementation (ARI: **0.8841**).
- Executed Spark SQL business analytics and generated five Tableau-compatible CSV exports in a Unity Catalog Volume.

## Technology Stack

| Category | Technologies |
|---|---|
| Programming | Python, SQL |
| Data Processing | Pandas, NumPy, PySpark, Apache Spark |
| Data Engineering | ETL, Delta Lake, Unity Catalog, Data Quality Checks |
| Machine Learning | Scikit-learn, PySpark MLlib, K-Means, StandardScaler |
| Analytics | RFM Analysis, Spark SQL, Databricks |
| Visualization | Tableau |
| Development | Jupyter Notebook, Databricks Notebooks, Git, GitHub |

## Project Architecture

```text
                Transaction Dataset
               final_transactions.csv
                         |
                         v
                1. EXTRACT
                  PySpark
             Explicit Schema Validation
             Data Quality Profiling
                         |
                         v
                2. TRANSFORM
                  PySpark
             Data Cleaning & Feature Engineering
             Customer RFM Aggregation
                         |
                         v
                  3. LOAD
             Unity Catalog + Delta Lake
             Silver: Transaction Data
             Gold: Customer RFM Data
                         |
              +----------+----------+
              |                     |
              v                     v
       4. CUSTOMER ANALYTICS    5. SQL ANALYTICS
          PySpark MLlib          Spark SQL
          StandardScaler         Business KPIs
          K-Means (k=3)          Revenue Analysis
              |                     |
              +----------+----------+
                         |
                         v
                 TABLEAU EXPORTS
              Five Analytical CSV Files
              Unity Catalog Volume
                         |
                         v
                 Tableau Dashboard
```

## Databricks Cloud Execution

**Execution status: completed for the ETL, machine learning, Delta Lake, SQL analytics and CSV export stages.** The notebook was run in Databricks Free Edition on serverless compute (Spark 4.2.0).

### Databricks storage objects

| Object | Unity Catalog name / path | Verified records |
|---|---|---:|
| Silver Delta table | `workspace.default.silver_transactions` | 4,410 |
| Gold Delta table | `workspace.default.gold_customer_rfm` | 350 |
| Tableau export Volume | `/Volumes/workspace/default/customer_behavior_data/tableau_exports/` | 5 CSV files |

Both Delta tables were read back from Unity Catalog and their Delta transaction history was inspected.

### Databricks execution results

| Stage | Validation result |
|---|---|
| Raw extraction | 4,410 rows; 9 columns; schema validated |
| Data quality | 0 null values; 0 exact duplicate rows; 0 duplicate transaction IDs |
| Transformation | 4,410 output rows; 1 zero-amount transaction flagged |
| Customer RFM | 350 customer records |
| PySpark MLlib K-Means | 3 clusters; silhouette score 0.7463 |
| Scikit-learn comparison | 95.43% aligned cluster agreement; ARI 0.8841 |
| Delta Lake read-back | Silver: 4,410 rows; Gold: 350 rows |
| Spark SQL | Executive KPIs and customer segment analytics executed |
| Tableau exports | All 5 CSV files generated and visible in the Volume |

### Customer and revenue analytics

The Spark SQL KPI query returned:

| Metric | Result |
|---|---:|
| Total transactions | 4,410 |
| Total revenue | 295,883.62 |
| Average order value | 67.09 |
| Unique customers | 350 |

### Customer segmentation results

| Segment | Customers | Average recency | Average frequency | Average monetary value | Segment revenue |
|---|---:|---:|---:|---:|---:|
| High-Value / Loyal | 117 | 0.70 | 17.62 | 1,311.14 | 153,403.86 |
| Mid-Tier / Regular | 201 | 1.19 | 10.15 | 620.97 | 124,814.51 |
| At-Risk / Lower-Spend | 32 | 7.63 | 9.66 | 552.04 | 17,665.25 |

*Cluster agreement measures similarity between two clustering implementations after aligning cluster labels. It is not classification accuracy.*

## Databricks Execution Screenshots

The following screenshots show the successful Databricks execution and verification steps.

### PySpark MLlib K-Means clustering

![Databricks PySpark MLlib K-Means results](databricks-kmeans-results.png)

### Spark SQL business analytics

![Databricks Spark SQL analytics results](databricks-sql-analytics.png)

### Unity Catalog Delta tables

![Unity Catalog Silver and Gold Delta tables](unity-catalog-delta-tables.png)

### Unity Catalog Tableau export files

![Unity Catalog Volume containing the five Tableau CSV exports](unity-catalog-tableau-exports.png)

## ETL Pipeline Implementation

### 1. Extract

Implemented in `databricks_etl/src/extract.py`.

- Reads transaction data using PySpark.
- Defines an explicit `StructType` schema for consistent data ingestion.
- Profiles missing values, duplicate records, transaction IDs and date ranges.
- Validates the extracted dataset.

**Databricks validation:** 4,410 records extracted, with zero null values and zero duplicate transaction IDs.

### 2. Transform

Implemented in `databricks_etl/src/transform.py`.

- Standardizes column names and data types.
- Performs data cleaning and duplicate checks.
- Flags zero-amount transactions and handles invalid or negative amounts.
- Creates derived analytical features:
  - Purchase year, month and day of week
  - Discount category
  - Transaction amount tier
  - High-rating indicator
  - Zero-amount transaction indicator
- Calculates customer-level RFM metrics:
  - Recency
  - Frequency
  - Monetary Value

**Databricks output:** 4,410 Silver transaction records and 350 customer-level RFM records.

### 3. Load — Delta Lake and Unity Catalog

The Databricks notebook writes the processed datasets as Unity Catalog managed Delta tables:

| Layer | Table | Records |
|---|---|---:|
| Silver | `workspace.default.silver_transactions` | 4,410 |
| Gold | `workspace.default.gold_customer_rfm` | 350 |

The notebook reads both tables back, validates their row counts and inspects Delta transaction history.

### 4. Customer Segmentation & Machine Learning

Implemented in `databricks_etl/src/analytics.py`.

1. Assembled customer RFM features.
2. Standardized features using PySpark MLlib `StandardScaler`.
3. Applied K-Means clustering with three clusters and seed 42.
4. Evaluated segmentation using the Silhouette Score.
5. Compared the resulting clusters with the existing Scikit-learn implementation using aligned cluster labels and Adjusted Rand Index.

| Evaluation Metric | Result |
|---|---:|
| Customers segmented | 350 |
| Number of clusters | 3 |
| Silhouette score | 0.7463 |
| Aligned cluster agreement | 95.43% |
| Adjusted Rand Index | 0.8841 |

### 5. Spark SQL Analytics

The Databricks notebook executes Spark SQL against the Unity Catalog Silver and Gold tables. The project also includes reusable analytical queries in `databricks_etl/sql/analytics_queries.sql`.

Analytics include:

- Executive business KPIs.
- Monthly revenue trends.
- City-wise revenue analysis.
- Top customers by revenue.
- Discount impact analysis.
- Customer segment performance.

## Tableau Dashboard and Exports

The Tableau dashboard brings together six views to explore customer behaviour and revenue performance:

1. **Revenue by Customer Segment** — compares revenue from At-Risk / Lower-Spend, High-Value / Loyal and Mid-Tier / Regular customers.
2. **Monthly Revenue Trend** — tracks revenue across February, March and April 2026.
3. **City-wise Revenue** — compares revenue across the six cities in the transaction dataset.
4. **Discount Analysis** — compares revenue from discounted and non-discounted transactions.
5. **Customer Distribution by Segment** — shows the number of customers in each RFM segment.
6. **Membership-wise Revenue** — compares revenue across Gold, Silver and Bronze membership types.

### Dashboard preview

![Customer Behaviour & Revenue Intelligence Dashboard](dashboard.png)

The dashboard is built from the Tableau-compatible analytical exports generated by the Databricks workflow. The export stage generated the following five CSV files in the Unity Catalog Volume:

`/Volumes/workspace/default/customer_behavior_data/tableau_exports/`

| Export | Rows |
|---|---:|
| `tableau_transactions_with_cluster.csv` | 4,410 |
| `tableau_customer_rfm_segments.csv` | 350 |
| `tableau_monthly_revenue.csv` | 3 |
| `tableau_city_revenue.csv` | 6 |
| `tableau_discount_analysis.csv` | 2 |

The CSV files were verified in the Databricks Volume browser. **The dashboard screenshot shown above is the repository preview; the Tableau workbook and its exported data are maintained separately.**

## Project Structure

```text
customer-behavior-revenue-intelligence/
│
├── databricks_etl/
│   ├── notebooks/
│   │   └── customer_behavior_etl_databricks.ipynb
│   ├── src/
│   │   ├── spark_session.py
│   │   ├── extract.py
│   │   ├── transform.py
│   │   ├── load.py
│   │   ├── analytics.py
│   │   ├── export_tableau.py
│   │   └── run_pipeline.py
│   ├── sql/
│   │   └── analytics_queries.sql
│   ├── tests/
│   │   └── validate_pipeline.py
│   ├── delta_tables/
│   ├── output/
│   ├── requirements.txt
│   └── README.md
│
├── data_cleaning.ipynb
├── customer_revenue_analysis_and_segmentation.ipynb
├── final_transactions.csv
├── final_transactions_with_cluster.csv
├── dashboard.png
├── databricks-kmeans-results.png
├── databricks-sql-analytics.png
├── unity-catalog-delta-tables.png
└── unity-catalog-tableau-exports.png
```

## Local Setup & Execution

The original modular PySpark and Delta Lake pipeline also supports local execution.

### Prerequisites

- Python 3.11+
- Java 17
- Git

### Installation

```bash
git clone https://github.com/Saanskrutii/customer-behavior-revenue-intelligence.git
cd customer-behavior-revenue-intelligence/databricks_etl

python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### Run the local ETL pipeline

```bash
python src/run_pipeline.py --register-sql-tables
```

### Run validation tests

```bash
python tests/validate_pipeline.py
```

## Databricks Notebook

The Databricks notebook is available at:

`databricks_etl/notebooks/customer_behavior_etl_databricks.ipynb`

It contains the end-to-end extraction, transformation, RFM, MLlib, Delta Lake, Spark SQL and Tableau export workflow. The cloud execution described above was performed in Databricks Free Edition using the Unity Catalog objects listed in this README.

## Future Enhancements

- Connect the generated CSV exports to the Tableau workbook and validate refreshed dashboard views.
- Schedule and orchestrate recurring ETL workflows.
- Extend customer analytics with predictive modelling.
- Develop customer churn prediction and personalized recommendation capabilities.
- Expand business intelligence reporting.

---

**Author:** Sanskruti Gosavi

**GitHub:** [Customer Behaviour & Revenue Intelligence System](https://github.com/Saanskrutii/customer-behavior-revenue-intelligence)
