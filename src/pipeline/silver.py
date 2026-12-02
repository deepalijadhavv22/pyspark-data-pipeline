"""Silver layer: clean, type, validate and de-duplicate.

Rows that fail a rule are not dropped silently: they go to a quarantine table
with the reason(s) and the original raw record, so they can be fixed and replayed.
"""

from __future__ import annotations

import logging

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from pipeline import schemas

log = logging.getLogger(__name__)

VALID_STATUSES = ["completed", "shipped", "pending", "cancelled", "returned"]

# Supported date layouts, picked by shape so one format never mis-parses another.
DATE_PATTERNS = [
    (r"^\d{4}-\d{2}-\d{2}$", "yyyy-MM-dd"),
    (r"^\d{2}-\d{2}-\d{4}$", "dd-MM-yyyy"),
    (r"^\d{2}/\d{2}/\d{4}$", "dd/MM/yyyy"),
]


# --------------------------------------------------------------------------- #
# Column helpers
# --------------------------------------------------------------------------- #
def blank_to_null(col: Column) -> Column:
    """Trim a string column; empty strings become NULL."""
    trimmed = F.trim(col)
    return F.when(F.length(trimmed) > 0, trimmed)


def strip_leading_zeros(col: Column) -> Column:
    """'0001234' -> '1234', '000' -> '0'. Blank -> NULL."""
    return F.regexp_replace(blank_to_null(col), r"^0+(?=.)", "")


def parse_date(col: Column) -> Column:
    """Parse yyyy-MM-dd, dd-MM-yyyy or dd/MM/yyyy. Anything else -> NULL."""
    value = blank_to_null(col)
    expr = None
    for regex, fmt in DATE_PATTERNS:
        parsed = F.to_date(value, fmt)
        expr = F.when(value.rlike(regex), parsed) if expr is None else expr.when(
            value.rlike(regex), parsed
        )
    return expr


def split_full_name(df: DataFrame, name_col: str = "customer_name") -> DataFrame:
    """Split a full name into first / middle / last name columns.

    'Amit Kumar Sharma' -> Amit | Kumar | Sharma
    'Neha Joshi'        -> Neha | NULL  | Joshi
    'Raj'               -> Raj  | NULL  | NULL
    """
    return (
        df.withColumn("_name_parts", F.split(F.col(name_col), " "))
        .withColumn("first_name", F.expr("element_at(_name_parts, 1)"))
        .withColumn(
            "middle_name",
            F.expr(
                "CASE WHEN size(_name_parts) > 2 "
                "THEN concat_ws(' ', slice(_name_parts, 2, size(_name_parts) - 2)) END"
            ),
        )
        .withColumn(
            "last_name",
            F.expr("CASE WHEN size(_name_parts) >= 2 THEN element_at(_name_parts, -1) END"),
        )
        .drop("_name_parts")
    )


# --------------------------------------------------------------------------- #
# Orders
# --------------------------------------------------------------------------- #
def order_rules() -> list[tuple[str, Column]]:
    """(reason, condition-that-means-the-row-is-bad) pairs.

    Built inside a function because Column objects need an active SparkSession.
    """
    return [
        ("missing_order_id", F.col("order_id").isNull()),
        ("missing_customer_id", F.col("customer_id").isNull()),
        ("missing_product_id", F.col("product_id").isNull()),
        ("invalid_order_date", F.col("order_date").isNull()),
        ("invalid_quantity", F.col("quantity").isNull() | (F.col("quantity") <= 0)),
        ("invalid_unit_price", F.col("unit_price").isNull() | (F.col("unit_price") < 0)),
        ("invalid_status", F.col("status").isNull() | ~F.col("status").isin(VALID_STATUSES)),
    ]


def standardize_orders(raw: DataFrame) -> DataFrame:
    """Type and normalise raw order columns, keeping the raw row as JSON."""
    return (
        raw.withColumn("_raw_record", F.to_json(F.struct(*schemas.ORDER_COLUMNS)))
        .withColumn("order_id", strip_leading_zeros(F.col("order_id")))
        .withColumn("customer_id", strip_leading_zeros(F.col("customer_id")))
        .withColumn("product_id", F.upper(blank_to_null(F.col("product_id"))))
        .withColumn("order_date", parse_date(F.col("order_date")))
        .withColumn("quantity", blank_to_null(F.col("quantity")).cast("int"))
        .withColumn("unit_price", blank_to_null(F.col("unit_price")).cast("decimal(10,2)"))
        .withColumn("status", F.lower(blank_to_null(F.col("status"))))
        .withColumn(
            "order_amount", (F.col("quantity") * F.col("unit_price")).cast("decimal(12,2)")
        )
    )


def clean_orders(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return (valid_orders, quarantined_orders).

    Applies the row rules in order_rules(), then keeps one row per order_id
    (duplicates are quarantined as 'duplicate_order_id').
    """
    reason = F.concat_ws(",", *[F.when(cond, F.lit(name)) for name, cond in order_rules()])
    checked = standardize_orders(raw).withColumn("_dq_reason", reason)

    passed = checked.filter(F.col("_dq_reason") == "")
    failed = checked.filter(F.col("_dq_reason") != "")

    w = Window.partitionBy("order_id").orderBy(
        F.col("order_date").desc(), F.col("order_amount").desc()
    )
    ranked = passed.withColumn("_rn", F.row_number().over(w))
    valid = ranked.filter(F.col("_rn") == 1).drop("_rn", "_dq_reason")
    duplicates = (
        ranked.filter(F.col("_rn") > 1)
        .drop("_rn")
        .withColumn("_dq_reason", F.lit("duplicate_order_id"))
    )

    quarantine = failed.unionByName(duplicates)
    return valid, quarantine


def remove_orphan_orders(
    orders: DataFrame, customers: DataFrame, products: DataFrame
) -> tuple[DataFrame, DataFrame]:
    """Quarantine orders whose customer or product does not exist.

    Dimension tables are small, so they are broadcast to avoid a shuffle.
    """
    cust_keys = F.broadcast(customers.select("customer_id").distinct())
    prod_keys = F.broadcast(products.select("product_id").distinct())

    unknown_customer = orders.join(cust_keys, "customer_id", "left_anti").withColumn(
        "_dq_reason", F.lit("unknown_customer")
    )
    known_customer = orders.join(cust_keys, "customer_id", "left_semi")

    unknown_product = known_customer.join(prod_keys, "product_id", "left_anti").withColumn(
        "_dq_reason", F.lit("unknown_product")
    )
    valid = known_customer.join(prod_keys, "product_id", "left_semi")

    return valid, unknown_customer.unionByName(unknown_product)


# --------------------------------------------------------------------------- #
# Dimensions
# --------------------------------------------------------------------------- #
def clean_customers(raw: DataFrame) -> DataFrame:
    df = (
        raw.withColumn("customer_id", strip_leading_zeros(F.col("customer_id")))
        .withColumn(
            "customer_name",
            F.initcap(F.regexp_replace(blank_to_null(F.col("customer_name")), r"\s+", " ")),
        )
        .withColumn("city", F.initcap(blank_to_null(F.col("city"))))
        .withColumn("signup_date", parse_date(F.col("signup_date")))
        .filter(F.col("customer_id").isNotNull())
    )
    w = Window.partitionBy("customer_id").orderBy(F.col("signup_date").asc_nulls_last())
    df = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    return split_full_name(df).select(
        "customer_id",
        "customer_name",
        "first_name",
        "middle_name",
        "last_name",
        "city",
        "signup_date",
    )


def clean_products(raw: DataFrame) -> DataFrame:
    return (
        raw.withColumn("product_id", F.upper(blank_to_null(F.col("product_id"))))
        .withColumn("product_name", blank_to_null(F.col("product_name")))
        .withColumn("category", F.initcap(blank_to_null(F.col("category"))))
        .filter(F.col("product_id").isNotNull())
        .dropDuplicates(["product_id"])
        .select("product_id", "product_name", "category")
    )


# --------------------------------------------------------------------------- #
# Layer runner
# --------------------------------------------------------------------------- #
ORDER_OUTPUT_COLUMNS = [
    "order_id",
    "customer_id",
    "product_id",
    "order_date",
    "quantity",
    "unit_price",
    "order_amount",
    "status",
    "_ingested_at",
    "_source_file",
]


def build_silver(bronze: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """Pure transformation (no I/O) so it is easy to unit test."""
    customers = clean_customers(bronze["customers"])
    products = clean_products(bronze["products"])

    valid, rule_failures = clean_orders(bronze["orders"])
    valid, orphans = remove_orphan_orders(valid, customers, products)

    quarantine = rule_failures.unionByName(orphans).select(
        *ORDER_OUTPUT_COLUMNS, "_dq_reason", "_raw_record"
    )
    return {
        "orders": valid.select(*ORDER_OUTPUT_COLUMNS),
        "customers": customers,
        "products": products,
        "quarantine_orders": quarantine,
    }


def run_silver(
    spark: SparkSession, bronze: dict[str, DataFrame], paths: dict
) -> dict[str, DataFrame]:
    """Build silver tables, write them, and return them read back from storage."""
    tables = build_silver(bronze)
    targets = {
        "orders": f"{paths['silver']}/orders",
        "customers": f"{paths['silver']}/customers",
        "products": f"{paths['silver']}/products",
        "quarantine_orders": f"{paths['quarantine']}/orders",
    }

    # Fact table partitioned by date: date filters only read the partitions they need.
    tables["orders"].write.mode("overwrite").partitionBy("order_date").parquet(targets["orders"])
    for name in ("customers", "products", "quarantine_orders"):
        tables[name].coalesce(1).write.mode("overwrite").parquet(targets[name])

    silver = {name: spark.read.parquet(path) for name, path in targets.items()}
    for name, df in silver.items():
        log.info("silver.%s: %d rows -> %s", name, df.count(), targets[name])
    return silver
