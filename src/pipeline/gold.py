"""Gold layer: business-ready aggregates built from silver tables."""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

log = logging.getLogger(__name__)

# Only these statuses count as revenue.
REVENUE_STATUSES = ["completed", "shipped"]


def revenue_orders(orders: DataFrame) -> DataFrame:
    return orders.filter(F.col("status").isin(REVENUE_STATUSES))


def daily_sales(orders: DataFrame) -> DataFrame:
    """Revenue per day with a 7-day rolling average (current day + previous 6 days)."""
    daily = (
        revenue_orders(orders)
        .groupBy("order_date")
        .agg(
            F.sum("order_amount").alias("total_revenue"),
            F.countDistinct("order_id").alias("order_count"),
            F.countDistinct("customer_id").alias("unique_customers"),
        )
        .withColumn("avg_order_value", F.round(F.col("total_revenue") / F.col("order_count"), 2))
        .withColumn("_day", F.datediff(F.col("order_date"), F.lit("1970-01-01").cast("date")))
    )
    # Range window on day number: correct even when some days have no sales.
    w = Window.orderBy("_day").rangeBetween(-6, 0)
    return (
        daily.withColumn("rolling_7d_avg_revenue", F.round(F.avg("total_revenue").over(w), 2))
        .drop("_day")
        .orderBy("order_date")
    )


def customer_summary(orders: DataFrame, customers: DataFrame) -> DataFrame:
    """Lifetime value per customer, a simple segment, and rank within their city."""
    stats = (
        revenue_orders(orders)
        .groupBy("customer_id")
        .agg(
            F.sum("order_amount").alias("total_spent"),
            F.countDistinct("order_id").alias("total_orders"),
            F.min("order_date").alias("first_order_date"),
            F.max("order_date").alias("last_order_date"),
        )
    )
    df = (
        customers.select("customer_id", "customer_name", "city")
        .join(stats, "customer_id", "left")
        .withColumn("total_spent", F.coalesce(F.col("total_spent"), F.lit(0)).cast("decimal(18,2)"))
        .withColumn("total_orders", F.coalesce(F.col("total_orders"), F.lit(0)))
        .withColumn(
            "segment",
            F.when(F.col("total_spent") >= 20000, "Gold")
            .when(F.col("total_spent") >= 5000, "Silver")
            .when(F.col("total_spent") > 0, "Bronze")
            .otherwise("Inactive"),
        )
    )
    city_rank = Window.partitionBy("city").orderBy(F.col("total_spent").desc())
    return df.withColumn("rank_in_city", F.dense_rank().over(city_rank)).orderBy(
        F.col("total_spent").desc(), "customer_id"
    )


def category_revenue(orders: DataFrame, products: DataFrame) -> DataFrame:
    """Revenue, units and revenue share per product category."""
    by_category = (
        revenue_orders(orders)
        .join(F.broadcast(products), "product_id")
        .groupBy("category")
        .agg(
            F.sum("order_amount").alias("total_revenue"),
            F.sum("quantity").alias("units_sold"),
            F.countDistinct("order_id").alias("order_count"),
        )
    )
    total = Window.partitionBy()
    return by_category.withColumn(
        "revenue_share_pct",
        F.round(F.col("total_revenue") * 100 / F.sum("total_revenue").over(total), 2),
    ).orderBy(F.col("total_revenue").desc())


def top_customer_per_day(orders: DataFrame) -> DataFrame:
    """Customer(s) with the largest total spend on each day (ties all kept)."""
    per_day = (
        revenue_orders(orders)
        .groupBy("order_date", "customer_id")
        .agg(
            F.sum("order_amount").alias("total_spent_day"),
            F.countDistinct("order_id").alias("orders_that_day"),
        )
    )
    w = Window.partitionBy("order_date").orderBy(F.col("total_spent_day").desc())
    return (
        per_day.withColumn("rnk", F.rank().over(w))
        .filter(F.col("rnk") == 1)
        .drop("rnk")
        .orderBy("order_date", "customer_id")
    )


def build_gold(silver: dict[str, DataFrame]) -> dict[str, DataFrame]:
    orders, customers, products = silver["orders"], silver["customers"], silver["products"]
    return {
        "daily_sales": daily_sales(orders),
        "customer_summary": customer_summary(orders, customers),
        "category_revenue": category_revenue(orders, products),
        "top_customer_per_day": top_customer_per_day(orders),
    }


def run_gold(silver: dict[str, DataFrame], paths: dict) -> dict[str, DataFrame]:
    """Write gold tables as Parquet (for engines) and CSV (easy to open and review)."""
    tables = build_gold(silver)
    for name, df in tables.items():
        df = df.coalesce(1)  # gold tables are small; one file each is easier to consume
        df.write.mode("overwrite").parquet(f"{paths['gold']}/parquet/{name}")
        df.write.mode("overwrite").option("header", True).csv(f"{paths['gold']}/csv/{name}")
        log.info("gold.%s: %d rows", name, df.count())
    return tables
