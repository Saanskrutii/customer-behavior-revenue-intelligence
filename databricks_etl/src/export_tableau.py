"""Export stage: produce flat CSVs compatible with the existing Tableau workbook."""

import os
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _write_single_csv(df: DataFrame, output_path: str) -> int:
    """Write a Spark DataFrame to a single flat CSV file for Tableau Desktop."""
    os.makedirs(os.path.dirname(os.path.abspath(output_path)), exist_ok=True)
    pdf = df.toPandas()
    pdf.to_csv(output_path, index=False)
    return len(pdf)


def export_for_tableau(
    transactions_df: DataFrame,
    customer_rfm_df: DataFrame,
    output_dir: str,
    use_aligned_cluster: bool = True,
) -> dict[str, dict]:
    """Export transaction-level, customer-level, and aggregated CSVs for Tableau.

    ``tableau_transactions_with_cluster.csv`` preserves the exact 10 columns
    expected by ``customer behavior and revenue intellgience dashboard.twb``:
    transaction_id, customer_id, amount, discount_applied, rating,
    membership_type, city, days_since_last_purchase, purchase_date, Cluster.
    """
    cluster_col = (
        "aligned_cluster"
        if use_aligned_cluster and "aligned_cluster" in customer_rfm_df.columns
        else "Cluster"
    )

    cluster_lookup = customer_rfm_df.select(
        "customer_id",
        F.col(cluster_col).alias("Cluster"),
    )

    tableau_tx = (
        transactions_df.join(cluster_lookup, on="customer_id", how="left")
        .select(
            "transaction_id",
            "customer_id",
            "amount",
            "discount_applied",
            "rating",
            "membership_type",
            "city",
            "days_since_last_purchase",
            "purchase_date",
            "Cluster",
        )
        .orderBy("transaction_id")
    )

    tableau_customers = (
        customer_rfm_df.select(
            "customer_id",
            "recency",
            "frequency",
            "monetary",
            "avg_order_value",
            "avg_rating",
            "discount_usage_rate",
            "city",
            "membership_type",
            "first_purchase_date",
            "last_purchase_date",
            "reference_date",
            F.col(cluster_col).alias("Cluster"),
            "segment_name",
        )
        .orderBy("customer_id")
    )

    monthly_revenue = (
        transactions_df.groupBy("purchase_month")
        .agg(
            F.count("transaction_id").alias("total_transactions"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.round(F.sum("amount"), 2).alias("total_revenue"),
            F.round(F.avg("amount"), 2).alias("avg_order_value"),
        )
        .orderBy("purchase_month")
    )

    city_revenue = (
        transactions_df.groupBy("city")
        .agg(
            F.count("transaction_id").alias("total_transactions"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.round(F.sum("amount"), 2).alias("total_revenue"),
            F.round(F.avg("amount"), 2).alias("avg_order_value"),
        )
        .orderBy(F.desc("total_revenue"))
    )

    discount_analysis = (
        transactions_df.groupBy("discount_applied", "discount_label")
        .agg(
            F.count("transaction_id").alias("total_transactions"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.round(F.sum("amount"), 2).alias("total_revenue"),
            F.round(F.avg("amount"), 2).alias("avg_order_value"),
        )
        .orderBy("discount_applied")
    )

    exports = {
        "tableau_transactions_with_cluster.csv": tableau_tx,
        "tableau_customer_rfm_segments.csv": tableau_customers,
        "tableau_monthly_revenue.csv": monthly_revenue,
        "tableau_city_revenue.csv": city_revenue,
        "tableau_discount_analysis.csv": discount_analysis,
    }

    summary = {}
    for filename, df in exports.items():
        path = os.path.join(output_dir, filename)
        rows = _write_single_csv(df, path)
        summary[filename] = {"path": path, "rows": rows, "columns": df.columns}
    return summary

