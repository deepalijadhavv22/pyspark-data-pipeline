"""Bronze layer: land raw files as-is (all strings) plus ingestion metadata."""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline import schemas

log = logging.getLogger(__name__)


def add_ingestion_metadata(df: DataFrame) -> DataFrame:
    return df.withColumn("_ingested_at", F.current_timestamp()).withColumn(
        "_source_file", F.input_file_name()
    )


def read_raw_orders(spark: SparkSession, path: str) -> DataFrame:
    df = spark.read.option("header", True).schema(schemas.RAW_ORDERS).csv(path)
    return add_ingestion_metadata(df)


def read_raw_customers(spark: SparkSession, path: str) -> DataFrame:
    df = spark.read.option("header", True).schema(schemas.RAW_CUSTOMERS).csv(path)
    return add_ingestion_metadata(df)


def read_raw_products(spark: SparkSession, path: str) -> DataFrame:
    # JSON Lines: one product object per line.
    df = spark.read.schema(schemas.RAW_PRODUCTS).json(path)
    return add_ingestion_metadata(df)


def run_bronze(spark: SparkSession, paths: dict) -> dict[str, DataFrame]:
    """Write each raw source to bronze Parquet and return the bronze tables."""
    sources = {
        "orders": read_raw_orders(spark, paths["raw_orders"]),
        "customers": read_raw_customers(spark, paths["raw_customers"]),
        "products": read_raw_products(spark, paths["raw_products"]),
    }
    bronze = {}
    for name, df in sources.items():
        target = f"{paths['bronze']}/{name}"
        df.write.mode("overwrite").parquet(target)
        bronze[name] = spark.read.parquet(target)
        log.info("bronze.%s: %d rows -> %s", name, bronze[name].count(), target)
    return bronze
