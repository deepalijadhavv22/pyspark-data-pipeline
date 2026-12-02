"""SparkSession factory with sensible defaults for local and cluster runs."""

from __future__ import annotations

from pyspark.sql import SparkSession

DEFAULT_CONF = {
    # Adaptive Query Execution: re-optimises joins and shuffle partitions at runtime.
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    # Small default for local runs; override per environment in config.
    "spark.sql.shuffle.partitions": "8",
    # Bad values become NULL (and are quarantined) instead of failing the job.
    "spark.sql.ansi.enabled": "false",
    "spark.sql.legacy.timeParserPolicy": "CORRECTED",
    # Only overwrite the partitions a run actually writes.
    "spark.sql.sources.partitionOverwriteMode": "dynamic",
    "spark.sql.session.timeZone": "UTC",
}


def get_spark(
    app_name: str = "pyspark-data-pipeline",
    master: str | None = "local[*]",
    extra_conf: dict | None = None,
) -> SparkSession:
    """Create (or reuse) a SparkSession."""
    builder = SparkSession.builder.appName(app_name)
    if master:
        builder = builder.master(master)
    conf = {**DEFAULT_CONF, **{k: str(v) for k, v in (extra_conf or {}).items()}}
    for key, value in conf.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
