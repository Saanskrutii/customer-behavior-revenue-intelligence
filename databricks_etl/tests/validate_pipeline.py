"""Validation and regression checks for the PySpark + Delta Lake ETL pipeline."""

import csv
import json
import os
import sys
import unittest

ETL_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PROJECT_ROOT = os.path.dirname(ETL_ROOT)
SRC_DIR = os.path.join(ETL_ROOT, "src")
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

from load import read_delta_table
from spark_session import get_spark_session


class TestDatabricksETLPipeline(unittest.TestCase):
    """Verify record counts, data quality, RFM math, Delta tables, and Tableau CSV parity."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.summary_path = os.path.join(ETL_ROOT, "output", "pipeline_summary.json")
        with open(cls.summary_path, encoding="utf-8") as f:
            cls.summary = json.load(f)

        cls.spark = get_spark_session(
            app_name="ValidateCustomerBehaviorETL",
            warehouse_dir=os.path.join(ETL_ROOT, "spark-warehouse"),
        )
        cls.silver_df = read_delta_table(
            cls.spark, os.path.join(ETL_ROOT, "delta_tables", "silver_transactions")
        )
        cls.gold_df = read_delta_table(
            cls.spark, os.path.join(ETL_ROOT, "delta_tables", "gold_customer_rfm")
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_extract_transform_load_counts(self) -> None:
        with open(os.path.join(PROJECT_ROOT, "final_transactions.csv"), newline="") as f:
            original_rows = sum(1 for _ in csv.DictReader(f))

        self.assertEqual(original_rows, 4410)
        self.assertEqual(self.summary["extract"]["row_count"], original_rows)
        self.assertEqual(self.summary["transform"]["output_records"], original_rows)
        self.assertEqual(self.summary["load"]["silver_transactions_readback_count"], original_rows)
        self.assertEqual(self.silver_df.count(), original_rows)
        self.assertEqual(self.gold_df.count(), 350)

    def test_no_nulls_or_duplicates_after_transform(self) -> None:
        for col_name in self.silver_df.columns:
            null_cnt = self.silver_df.filter(self.silver_df[col_name].isNull()).count()
            self.assertEqual(null_cnt, 0, f"Null found in silver column {col_name}")

        self.assertEqual(
            self.silver_df.select("transaction_id").distinct().count(),
            self.silver_df.count(),
        )
        self.assertEqual(
            self.gold_df.select("customer_id").distinct().count(),
            self.gold_df.count(),
        )

    def test_rfm_calculations_and_three_segments(self) -> None:
        from pyspark.sql import functions as F

        # Validate total monetary equals total transaction revenue
        silver_rev = round(self.silver_df.agg(F.sum("amount")).collect()[0][0], 2)
        gold_rev = round(self.gold_df.agg(F.sum("monetary")).collect()[0][0], 2)
        self.assertAlmostEqual(silver_rev, 295883.62, places=2)
        self.assertAlmostEqual(gold_rev, silver_rev, places=2)

        # Validate total frequency equals total transactions
        total_freq = self.gold_df.agg(F.sum("frequency")).collect()[0][0]
        self.assertEqual(total_freq, 4410)

        # Validate 3 distinct clusters and segment names exist
        clusters = sorted(r[0] for r in self.gold_df.select("Cluster").distinct().collect())
        self.assertEqual(clusters, [0, 1, 2])
        segments = self.gold_df.select("segment_name").distinct().count()
        self.assertEqual(segments, 3)

    def test_tableau_csv_schema_and_kpi_parity(self) -> None:
        tx_csv = os.path.join(ETL_ROOT, "output", "tableau_transactions_with_cluster.csv")
        orig_csv = os.path.join(PROJECT_ROOT, "final_transactions_with_cluster.csv")

        with open(orig_csv, newline="") as f:
            orig_reader = csv.DictReader(f)
            orig_cols = orig_reader.fieldnames
            orig_rows = list(orig_reader)

        with open(tx_csv, newline="") as f:
            new_reader = csv.DictReader(f)
            new_cols = new_reader.fieldnames
            new_rows = list(new_reader)

        self.assertEqual(new_cols, orig_cols)
        self.assertEqual(len(new_rows), len(orig_rows))

        new_rev = round(sum(float(r["amount"]) for r in new_rows), 2)
        orig_rev = round(sum(float(r["amount"]) for r in orig_rows), 2)
        self.assertAlmostEqual(new_rev, orig_rev, places=2)


if __name__ == "__main__":
    unittest.main(verbosity=2)

