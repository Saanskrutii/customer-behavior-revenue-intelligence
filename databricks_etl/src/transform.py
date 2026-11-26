"""Transform stage: cleaning, standardization, calculated fields, and customer RFM aggregation."""

import re
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DoubleType, IntegerType


def _standardize_col_name(name: str) -> str:
    """Convert column names to lowercase snake_case."""
    cleaned = re.sub(r"[^a-zA-Z0-9]+", "_", name.strip().lower())
    return cleaned.strip("_")


def clean_and_enrich_transactions(df: DataFrame) -> tuple[DataFrame, dict]:
    """Standardize, clean, deduplicate, and enrich transaction records.

    Design note on zero-amount transactions:
    In the source dataset, 1 row (transaction_id=4340) has amount=0.0 due to
    2-decimal rounding during the original spend split. Negative amounts are
    dropped, while amount == 0.0 is flagged (``is_zero_amount``) and retained
    so that downstream KPIs preserve exact parity (4,410 transactions,
    $295,883.62 revenue, 7.94% engagement) with the existing Tableau dashboard.
    """
    input_count = df.count()

    # 1. Standardize column names
    standardized = df
    for col_name in df.columns:
        new_name = _standardize_col_name(col_name)
        if new_name != col_name:
            standardized = standardized.withColumnRenamed(col_name, new_name)

    # 2. Enforce explicit data types and trim string fields
    typed = (
        standardized.withColumn("transaction_id", F.col("transaction_id").cast(IntegerType()))
        .withColumn("customer_id", F.col("customer_id").cast(IntegerType()))
        .withColumn("amount", F.round(F.col("amount").cast(DoubleType()), 2))
        .withColumn("discount_applied", F.col("discount_applied").cast(IntegerType()))
        .withColumn("rating", F.round(F.col("rating").cast(DoubleType()), 2))
        .withColumn("membership_type", F.trim(F.col("membership_type")))
        .withColumn("city", F.trim(F.col("city")))
        .withColumn(
            "days_since_last_purchase",
            F.col("days_since_last_purchase").cast(IntegerType()),
        )
        .withColumn("purchase_date", F.to_date(F.col("purchase_date"), "yyyy-MM-dd").cast(DateType()))
    )

    # 3. Drop rows missing critical identifiers or measures
    valid_keys = typed.dropna(
        subset=["transaction_id", "customer_id", "amount", "purchase_date"]
    )
    after_null_drop = valid_keys.count()
    dropped_null_critical = input_count - after_null_drop

    # 4. Fill non-critical descriptive nulls defensively
    filled = valid_keys.fillna(
        {
            "discount_applied": 0,
            "membership_type": "Unknown",
            "city": "Unknown",
        }
    )

    # 5. Remove duplicate transactions by transaction_id
    deduped = filled.dropDuplicates(["transaction_id"])
    after_dedup = deduped.count()
    dropped_duplicates = after_null_drop - after_dedup

    # 6. Remove invalid negative amounts; retain & flag zero-amount edge case
    valid_amounts = deduped.filter(F.col("amount") >= 0.0)
    after_amount_filter = valid_amounts.count()
    dropped_negative_amounts = after_dedup - after_amount_filter

    zero_amount_flagged = valid_amounts.filter(F.col("amount") == 0.0).count()

    # 7. Add calculated fields for analytics & reporting
    enriched = (
        valid_amounts.withColumn("purchase_year", F.year("purchase_date"))
        .withColumn("purchase_month", F.date_format("purchase_date", "yyyy-MM"))
        .withColumn("purchase_day_of_week", F.date_format("purchase_date", "EEEE"))
        .withColumn(
            "discount_label",
            F.when(F.col("discount_applied") == 1, F.lit("Discount Applied")).otherwise(
                F.lit("No Discount")
            ),
        )
        .withColumn(
            "amount_tier",
            F.when(F.col("amount") < 50.0, F.lit("Low (<50)"))
            .when(F.col("amount") < 150.0, F.lit("Medium (50-149.99)"))
            .otherwise(F.lit("High (150+)")),
        )
        .withColumn("is_high_rating", F.col("rating") >= 4.5)
        .withColumn("is_zero_amount", F.col("amount") == 0.0)
        .orderBy("transaction_id")
    )

    report = {
        "input_records": input_count,
        "dropped_null_critical": dropped_null_critical,
        "dropped_duplicates": dropped_duplicates,
        "dropped_negative_amounts": dropped_negative_amounts,
        "zero_amount_flagged": zero_amount_flagged,
        "output_records": enriched.count(),
    }
    return enriched, report


def build_customer_rfm(transactions_df: DataFrame) -> DataFrame:
    """Aggregate cleaned transactions to customer-level RFM metrics.

    Preserves the exact RFM definition from the original notebook:
    - reference_date = max(purchase_date) across the transaction dataset
    - recency = (reference_date - max(purchase_date for customer)) in days
    - frequency = count of transactions per customer
    - monetary = total spend (sum of amount) per customer
    """
    reference_date = transactions_df.agg(F.max("purchase_date")).collect()[0][0]

    customer_rfm = (
        transactions_df.groupBy("customer_id")
        .agg(
            F.datediff(F.lit(reference_date), F.max("purchase_date")).alias("recency"),
            F.count("transaction_id").cast(IntegerType()).alias("frequency"),
            F.round(F.sum("amount"), 2).alias("monetary"),
            F.round(F.avg("amount"), 2).alias("avg_order_value"),
            F.round(F.avg("rating"), 2).alias("avg_rating"),
            F.round(F.avg("discount_applied"), 4).alias("discount_usage_rate"),
            F.min("purchase_date").alias("first_purchase_date"),
            F.max("purchase_date").alias("last_purchase_date"),
            F.first("city").alias("city"),
            F.first("membership_type").alias("membership_type"),
            F.first("days_since_last_purchase").alias("days_since_last_purchase"),
        )
        .withColumn("reference_date", F.lit(reference_date).cast(DateType()))
        .orderBy("customer_id")
    )
    return customer_rfm

