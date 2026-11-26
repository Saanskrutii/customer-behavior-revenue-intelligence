"""End-to-end orchestrator for the PySpark + Delta Lake ETL pipeline."""

import argparse
import json
import os
import sys

# Ensure sibling modules resolve when invoked as a script
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
if CURRENT_DIR not in sys.path:
    sys.path.insert(0, CURRENT_DIR)

from analytics import compare_with_existing_clusters, run_rfm_kmeans_pyspark
from export_tableau import export_for_tableau
from extract import extract_transactions
from load import get_delta_table_history, read_delta_table, save_as_delta
from spark_session import get_spark_session
from transform import build_customer_rfm, clean_and_enrich_transactions


def run_etl_pipeline(
    project_root: str,
    etl_root: str,
    register_sql_tables: bool = False,
) -> dict:
    """Execute Extract -> Transform -> Load -> Analytics -> Export end-to-end."""
    source_csv = os.path.join(project_root, "final_transactions.csv")
    existing_cluster_csv = os.path.join(project_root, "final_transactions_with_cluster.csv")

    delta_dir = os.path.join(etl_root, "delta_tables")
    silver_tx_path = os.path.join(delta_dir, "silver_transactions")
    gold_rfm_path = os.path.join(delta_dir, "gold_customer_rfm")
    output_dir = os.path.join(etl_root, "output")
    warehouse_dir = os.path.join(etl_root, "spark-warehouse")

    spark = get_spark_session(warehouse_dir=warehouse_dir)
    try:
        # 1. EXTRACT
        raw_tx_df, extract_report = extract_transactions(spark, source_csv)

        # 2. TRANSFORM
        cleaned_tx_df, transform_report = clean_and_enrich_transactions(raw_tx_df)
        rfm_df = build_customer_rfm(cleaned_tx_df)

        # 3. ANALYTICS (RFM + K-Means k=3 + Comparison with existing model)
        clustered_rfm_df, clustering_report = run_rfm_kmeans_pyspark(rfm_df, k=3, seed=42)
        aligned_rfm_df, comparison_report = compare_with_existing_clusters(
            spark, clustered_rfm_df, existing_cluster_csv
        )

        # 4. LOAD (Save as Delta Lake tables + demonstrate read-back)
        tx_table = "silver_transactions" if register_sql_tables else None
        rfm_table = "gold_customer_rfm" if register_sql_tables else None

        save_as_delta(cleaned_tx_df, silver_tx_path, table_name=tx_table)
        save_as_delta(aligned_rfm_df, gold_rfm_path, table_name=rfm_table)

        tx_readback = read_delta_table(spark, silver_tx_path)
        rfm_readback = read_delta_table(spark, gold_rfm_path)

        tx_history_count = get_delta_table_history(spark, silver_tx_path).count()
        rfm_history_count = get_delta_table_history(spark, gold_rfm_path).count()

        load_report = {
            "silver_transactions_delta_path": silver_tx_path,
            "silver_transactions_readback_count": tx_readback.count(),
            "silver_transactions_history_versions": tx_history_count,
            "gold_customer_rfm_delta_path": gold_rfm_path,
            "gold_customer_rfm_readback_count": rfm_readback.count(),
            "gold_customer_rfm_history_versions": rfm_history_count,
        }

        # 5. EXPORT FOR TABLEAU (using the Delta read-back DataFrames)
        export_report = export_for_tableau(tx_readback, rfm_readback, output_dir)

        summary = {
            "extract": extract_report,
            "transform": transform_report,
            "load": load_report,
            "clustering": clustering_report,
            "comparison_with_existing": comparison_report,
            "tableau_exports": export_report,
        }

        os.makedirs(output_dir, exist_ok=True)
        summary_path = os.path.join(output_dir, "pipeline_summary.json")
        with open(summary_path, "w", encoding="utf-8") as f:
            json.dump(summary, f, indent=2)

        return summary
    finally:
        spark.stop()


def main() -> None:
    default_etl_root = os.path.dirname(CURRENT_DIR)
    default_project_root = os.path.dirname(default_etl_root)

    parser = argparse.ArgumentParser(
        description="Run Customer Behavior & Revenue Intelligence PySpark + Delta ETL."
    )
    parser.add_argument("--project-root", default=default_project_root)
    parser.add_argument("--etl-root", default=default_etl_root)
    parser.add_argument("--register-sql-tables", action="store_true")
    args = parser.parse_args()

    summary = run_etl_pipeline(
        project_root=os.path.abspath(args.project_root),
        etl_root=os.path.abspath(args.etl_root),
        register_sql_tables=args.register_sql_tables,
    )
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()

