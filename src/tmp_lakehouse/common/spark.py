"""Single place that provides the SparkSession: local (Docker) or Databricks."""

import os

from pyspark.sql import SparkSession


def on_databricks() -> bool:
    """Databricks sets this variable on every cluster and serverless task."""
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def get_spark(app_name: str = "tmp-lakehouse") -> SparkSession:
    """Return the SparkSession.

    On Databricks the platform already runs Spark with Delta and Unity Catalog: reuse it
    (serverless forbids sparkContext and most configs, so touch nothing).
    Locally: build a 2-thread SparkSession with Delta Lake enabled.
    """
    if on_databricks():
        return SparkSession.builder.getOrCreate()

    from delta import configure_spark_with_delta_pip  # local only (delta-spark package)

    builder = (
        SparkSession.builder.master("local[2]")  # 2 CPU threads, no cluster
        .appName(app_name)
        # Enable Delta Lake: SQL extensions + Delta-aware catalog
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        # Default is 200 shuffle partitions: far too many for local data
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "2g")
        .config("spark.ui.enabled", "false")
    )
    ivy_dir = os.environ.get("SPARK_IVY_DIR")
    if ivy_dir:  # set by docker-compose: cache Delta jars in a volume
        builder = builder.config("spark.jars.ivy", ivy_dir)

    # Adds the Delta jars matching the installed delta-spark version
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("WARN")
    return session
