"""SparkSession factory supporting both Databricks Runtime and local Delta Lake execution."""

import os
from pyspark.sql import SparkSession


def is_databricks() -> bool:
    """Return True when running inside a Databricks Runtime environment."""
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def get_spark_session(
    app_name: str = "CustomerBehaviorRevenueETL",
    warehouse_dir: str | None = None,
) -> SparkSession:
    """Create or retrieve a Delta-enabled SparkSession.

    In Databricks, Delta Lake extensions are pre-configured by the runtime.
    Locally, ``delta.configure_spark_with_delta_pip`` attaches the Delta Lake
    SQL extension and catalog automatically.
    """
    if is_databricks():
        spark = SparkSession.builder.appName(app_name).getOrCreate()
        spark.sparkContext.setLogLevel("WARN")
        return spark

    from delta import configure_spark_with_delta_pip

    if not os.environ.get("JAVA_HOME"):
        homebrew_jdk17 = "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"
        if os.path.isdir(homebrew_jdk17):
            os.environ["JAVA_HOME"] = homebrew_jdk17

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
    )

    if warehouse_dir:
        builder = builder.config("spark.sql.warehouse.dir", os.path.abspath(warehouse_dir))

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
