"""Extract stage: schema definition, CSV ingestion, and data quality profiling."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# Explicit schema matching the existing final_transactions.csv dataset
TRANSACTION_SCHEMA = StructType(
    [
        StructField("transaction_id", IntegerType(), nullable=False),
        StructField("customer_id", IntegerType(), nullable=False),
        StructField("amount", DoubleType(), nullable=False),
        StructField("discount_applied", IntegerType(), nullable=True),
        StructField("rating", DoubleType(), nullable=True),
        StructField("membership_type", StringType(), nullable=True),
        StructField("city", StringType(), nullable=True),
        StructField("days_since_last_purchase", IntegerType(), nullable=True),
        StructField("purchase_date", DateType(), nullable=True),
    ]
)


def profile_dataframe(df: DataFrame) -> dict:
    """Compute missing-value, duplicate, and range checks on a Spark DataFrame."""
    total_rows = df.count()
    distinct_rows = df.distinct().count()
    exact_duplicates = total_rows - distinct_rows

    null_exprs = [
        F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c)
        for c in df.columns
    ]
    null_row = df.agg(*null_exprs).collect()[0].asDict()

    dup_tx_id = 0
    if "transaction_id" in df.columns:
        dup_tx_id = total_rows - df.select("transaction_id").distinct().count()

    zero_amount_count = 0
    negative_amount_count = 0
    if "amount" in df.columns:
        amt_stats = df.agg(
            F.sum(F.when(F.col("amount") == 0, 1).otherwise(0)).alias("zero_amt"),
            F.sum(F.when(F.col("amount") < 0, 1).otherwise(0)).alias("neg_amt"),
        ).collect()[0]
        zero_amount_count = int(amt_stats["zero_amt"] or 0)
        negative_amount_count = int(amt_stats["neg_amt"] or 0)

    date_bounds = {}
    if "purchase_date" in df.columns:
        bounds = df.agg(
            F.min("purchase_date").alias("min_date"),
            F.max("purchase_date").alias("max_date"),
        ).collect()[0]
        date_bounds = {
            "min_purchase_date": str(bounds["min_date"]),
            "max_purchase_date": str(bounds["max_date"]),
        }

    return {
        "row_count": total_rows,
        "column_count": len(df.columns),
        "columns": df.columns,
        "dtypes": dict(df.dtypes),
        "null_counts": {k: int(v or 0) for k, v in null_row.items()},
        "exact_duplicate_rows": int(exact_duplicates),
        "duplicate_transaction_ids": int(dup_tx_id),
        "zero_amount_rows": zero_amount_count,
        "negative_amount_rows": negative_amount_count,
        **date_bounds,
    }


def extract_transactions(spark: SparkSession, csv_path: str) -> tuple[DataFrame, dict]:
    """Read the existing transaction CSV with an explicit schema and return (df, profile).

    Reads an untyped count first to verify that enforcing ``TRANSACTION_SCHEMA``
    does not silently coerce or drop any source records.
    """
    raw_untyped_count = (
        spark.read.option("header", "true").csv(csv_path).count()
    )

    df = (
        spark.read.option("header", "true")
        .option("dateFormat", "yyyy-MM-dd")
        .option("mode", "PERMISSIVE")
        .schema(TRANSACTION_SCHEMA)
        .csv(csv_path)
    )

    profile = profile_dataframe(df)
    profile["source_path"] = csv_path
    profile["raw_untyped_row_count"] = raw_untyped_count
    profile["schema_validated"] = (
        profile["row_count"] == raw_untyped_count
        and all(v == 0 for v in profile["null_counts"].values())
    )
    return df, profile

