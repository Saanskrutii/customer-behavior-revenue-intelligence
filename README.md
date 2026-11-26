# Customer Behaviour & Revenue Intelligence System

An end-to-end customer analytics and data engineering project that transforms transaction data into actionable business insights using Python, PySpark, Delta Lake, Machine Learning, SQL and Tableau.

## Project Overview

This project analyses customer purchasing behaviour, revenue trends and customer segments using transaction-level data. It extends a Python-based analytics project with a modular PySpark ETL pipeline, Delta Lake storage, RFM analysis and K-Means customer segmentation.

The pipeline processes transaction records into structured analytical datasets and generates Tableau-compatible exports for business intelligence and visualization.

## Key Highlights

- Processed **4,410 transaction records** across **350 unique customers**.
- Built an end-to-end ETL pipeline using **PySpark and Delta Lake**.
- Implemented data quality checks, schema validation and customer-level RFM aggregation.
- Applied **PySpark MLlib K-Means** to segment customers into three groups.
- Achieved a **0.7463 silhouette score** for customer clustering.
- Obtained **95.43% cluster agreement** with the existing Scikit-learn implementation.
- Created Spark SQL queries and Tableau-ready analytical datasets.

## Technology Stack

| Category | Technologies |
|---|---|
| Programming | Python, SQL |
| Data Processing | Pandas, NumPy, PySpark, Apache Spark |
| Data Engineering | ETL, Delta Lake, Data Quality Checks |
| Machine Learning | Scikit-learn, PySpark MLlib, K-Means |
| Analytics | RFM Analysis, Spark SQL |
| Visualization | Tableau |
| Development | Jupyter Notebook, Databricks-compatible Notebook, Git, GitHub |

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
             Data Cleaning & Standardization
             Feature Engineering
             Customer RFM Aggregation
                         |
                         v
                  3. LOAD
                 Delta Lake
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
              Analytical CSV Datasets
                         |
                         v
                 Tableau Dashboard
```

## ETL Pipeline Implementation

### 1. Extract

Implemented in `databricks_etl/src/extract.py`.

- Reads transaction data using PySpark.
- Defines an explicit `StructType` schema for consistent data ingestion.
- Profiles missing values, duplicate records, transaction IDs and date ranges.
- Validates the extracted dataset.

**Validation:** 4,410 records extracted, with zero null values and zero duplicate transaction IDs.

### 2. Transform

Implemented in `databricks_etl/src/transform.py`.

- Standardizes column names and data types.
- Performs data cleaning and duplicate checks.
- Handles invalid and negative transaction amounts.
- Creates derived analytical features:
  - Purchase month
  - Discount category
  - Transaction amount tier
  - High-rating indicator
  - Zero-amount transaction indicator
- Calculates customer-level RFM metrics:
  - Recency
  - Frequency
  - Monetary Value

**Output:** Customer-level RFM dataset containing 350 unique customers.

### 3. Load

Implemented in `databricks_etl/src/load.py`.

Uses Delta Lake to persist structured datasets:

| Layer | Dataset | Records |
|---|---|---:|
| Silver | `silver_transactions` | 4,410 |
| Gold | `gold_customer_rfm` | 350 |

- Writes transformed datasets in Delta format.
- Reads persisted Delta tables back for validation.
- Inspects Delta transaction history.

## Customer Segmentation & Machine Learning

Implemented in `databricks_etl/src/analytics.py`.

Applied a machine learning pipeline using PySpark MLlib:

1. Assembled customer RFM features.
2. Standardized features using `StandardScaler`.
3. Applied K-Means clustering with three clusters.
4. Evaluated segmentation using the Silhouette Score.
5. Compared the resulting clusters with the original Scikit-learn implementation.

### Clustering Results

| Evaluation Metric | Result |
|---|---:|
| Customers Segmented | 350 |
| Number of Clusters | 3 |
| Silhouette Score | 0.7463 |
| Cluster Agreement | 95.43% |
| Adjusted Rand Index | 0.8841 |

The three customer groups are:

- **High-Value / Loyal:** Customers with higher monetary value and purchasing activity.
- **Mid-Tier / Regular:** Customers with moderate purchasing activity and spending.
- **At-Risk / Lower-Spend:** Customers with comparatively lower spending and purchasing activity.

*Note: Cluster agreement measures similarity between two clustering implementations after aligning cluster labels. It is not classification accuracy.*

## SQL Analytics

Implemented in `databricks_etl/sql/analytics_queries.sql`.

Includes analytical queries for:

- Executive business KPIs.
- Monthly revenue trends.
- City-wise revenue analysis.
- Top customers by revenue.
- Discount impact analysis.
- Customer segment performance.

## Tableau Dashboard

The project includes a Tableau dashboard for exploring customer and revenue performance.

![Customer Behaviour & Revenue Intelligence Dashboard](dashboard.png)

Dashboard components include:

- Total revenue, transaction count and average order value.
- Monthly revenue trends.
- City-wise revenue performance.
- Customer segmentation.
- Top customer analysis.
- Discount impact analysis.

### Tableau Integration

The ETL pipeline generates five Tableau-compatible CSV datasets:

1. `tableau_transactions_with_cluster.csv`
2. `tableau_customer_rfm_segments.csv`
3. `tableau_monthly_revenue.csv`
4. `tableau_city_revenue.csv`
5. `tableau_discount_analysis.csv`

These datasets support integration with the existing Tableau workbook.

## Project Structure

```text
customer-behavior-revenue-intelligence/
│
├── databricks_etl/
│   ├── notebooks/
│   │   └── customer_behavior_etl_databricks.ipynb
│   │
│   ├── src/
│   │   ├── spark_session.py
│   │   ├── extract.py
│   │   ├── transform.py
│   │   ├── load.py
│   │   ├── analytics.py
│   │   ├── export_tableau.py
│   │   └── run_pipeline.py
│   │
│   ├── sql/
│   │   └── analytics_queries.sql
│   │
│   ├── tests/
│   │   └── validate_pipeline.py
│   │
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
└── README.md
```

## Local Setup & Execution

The PySpark and Delta Lake pipeline has been tested locally using PySpark 3.5.3, Delta Lake 3.2.1 and Java 17.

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

### Run the ETL Pipeline

```bash
python src/run_pipeline.py --register-sql-tables
```

### Run Validation Tests

```bash
python tests/validate_pipeline.py
```

## Databricks Compatibility & Execution Status

The project includes a Databricks-compatible notebook:

`databricks_etl/notebooks/customer_behavior_etl_databricks.ipynb`

The notebook is prepared for execution in a Databricks environment. However, cloud workspace execution and deployment have not yet been completed.

**Environment validation:** The ETL implementation and Delta Lake workflows have been tested locally. Databricks cloud execution remains a future step.

## Future Enhancements

- Complete cloud execution using Databricks.
- Schedule and orchestrate recurring ETL workflows.
- Extend customer analytics with predictive modelling.
- Develop customer churn prediction and personalized recommendation capabilities.
- Expand business intelligence reporting.

---

**Author:** Sanskruti Gosavi

**GitHub:** [Customer Behaviour & Revenue Intelligence System](https://github.com/Saanskrutii/customer-behavior-revenue-intelligence)

