"""Load stage: persist cleaned transactions and customer RFM tables in Delta Lake."""

import os
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


def save_as_delta(
    df: DataFrame,
    delta_path: str,
    table_name: str | None = None,
    mode: str = "overwrite",
) -> None:
    """Write a PySpark DataFrame to Delta Lake and optionally register a SQL table."""
    abs_path = os.path.abspath(delta_path)
    os.makedirs(os.path.dirname(abs_path), exist_ok=True)

    (
        df.write.format("delta")
        .mode(mode)
        .option("overwriteSchema", "true")
        .save(abs_path)
    )

    if table_name:
        spark = df.sparkSession
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {table_name} "
            f"USING DELTA LOCATION '{abs_path}'"
        )


def read_delta_table(spark: SparkSession, delta_path: str) -> DataFrame:
    """Read a Delta Lake table back into a PySpark DataFrame."""
    abs_path = os.path.abspath(delta_path)
    return spark.read.format("delta").load(abs_path)


def get_delta_table_history(spark: SparkSession, delta_path: str, limit: int = 5) -> DataFrame:
    """Return Delta Lake transaction log history for auditing and time-travel visibility."""
    abs_path = os.path.abspath(delta_path)
    delta_tbl = DeltaTable.forPath(spark, abs_path)
    return delta_tbl.history(limit)

