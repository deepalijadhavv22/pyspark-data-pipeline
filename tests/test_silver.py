import datetime as dt
from decimal import Decimal

from pyspark.sql import functions as F

from pipeline import schemas
from pipeline.silver import (
    clean_customers,
    clean_orders,
    clean_products,
    parse_date,
    remove_orphan_orders,
    split_full_name,
    strip_leading_zeros,
)


def _orders(spark, rows):
    return spark.createDataFrame(rows, schemas.RAW_ORDERS)


def test_strip_leading_zeros(spark):
    df = spark.createDataFrame([("0001234",), ("0",), ("000",), (" 0042 ",), ("",), (None,)], ["id"])
    result = [r.id for r in df.select(strip_leading_zeros(F.col("id")).alias("id")).collect()]
    assert result == ["1234", "0", "0", "42", None, None]


def test_parse_date_supports_multiple_formats(spark):
    df = spark.createDataFrame(
        [("2024-01-05",), ("05-01-2024",), ("05/01/2024",), ("2024-13-45",), ("Jan 5",), (None,)],
        ["d"],
    )
    result = [r.d for r in df.select(parse_date(F.col("d")).alias("d")).collect()]
    jan5 = dt.date(2024, 1, 5)
    assert result == [jan5, jan5, jan5, None, None, None]


def test_split_full_name(spark):
    df = spark.createDataFrame([("Amit Kumar Sharma",), ("Neha Joshi",), ("Raj",)], ["customer_name"])
    rows = split_full_name(df).collect()
    assert [(r.first_name, r.middle_name, r.last_name) for r in rows] == [
        ("Amit", "Kumar", "Sharma"),
        ("Neha", None, "Joshi"),
        ("Raj", None, None),
    ]


def test_clean_orders_types_valid_rows(spark):
    raw = _orders(spark, [("0001001", "00101", "p001", "01-01-2024", "2", "799.00", " Completed ")])
    valid, quarantine = clean_orders(raw)
    row = valid.collect()[0]

    assert quarantine.count() == 0
    assert row.order_id == "1001"
    assert row.customer_id == "101"
    assert row.product_id == "P001"
    assert row.order_date == dt.date(2024, 1, 1)
    assert row.quantity == 2
    assert row.order_amount == Decimal("1598.00")
    assert row.status == "completed"


def test_clean_orders_quarantines_bad_rows_with_reasons(spark):
    raw = _orders(
        spark,
        [
            ("1", "101", "P001", "2024-01-01", "1", "10.00", "completed"),  # valid
            ("1", "101", "P001", "2024-01-01", "1", "10.00", "completed"),  # duplicate
            ("2", "101", "P001", "2024-01-01", "-1", "10.00", "completed"),  # bad quantity
            ("3", "101", "P001", "2024-99-01", "1", "10.00", "completed"),  # bad date
            ("4", None, "P001", "2024-01-01", "1", "abc", "lost"),  # 3 problems
        ],
    )
    valid, quarantine = clean_orders(raw)

    assert valid.count() == 1
    reasons = {r.order_id: r._dq_reason for r in quarantine.collect()}
    assert reasons == {
        "1": "duplicate_order_id",
        "2": "invalid_quantity",
        "3": "invalid_order_date",
        "4": "missing_customer_id,invalid_unit_price,invalid_status",
    }
    # The original raw values are kept for replay.
    raw_bad_date = quarantine.filter("order_id = '3'").first()._raw_record
    assert "2024-99-01" in raw_bad_date


def test_remove_orphan_orders(spark):
    raw = _orders(
        spark,
        [
            ("1", "101", "P001", "2024-01-01", "1", "10.00", "completed"),
            ("2", "999", "P001", "2024-01-01", "1", "10.00", "completed"),
            ("3", "101", "P999", "2024-01-01", "1", "10.00", "completed"),
        ],
    )
    orders, _ = clean_orders(raw)
    customers = spark.createDataFrame([("101",)], ["customer_id"])
    products = spark.createDataFrame([("P001",)], ["product_id"])

    valid, orphans = remove_orphan_orders(orders, customers, products)

    assert [r.order_id for r in valid.collect()] == ["1"]
    assert {r.order_id: r._dq_reason for r in orphans.collect()} == {
        "2": "unknown_customer",
        "3": "unknown_product",
    }


def test_clean_customers_dedupes_and_normalises(spark):
    raw = spark.createDataFrame(
        [
            ("101", "  priya   patil ", "mumbai", "15-02-2023"),
            ("00101", "Priya Patil", "Mumbai", "2023-02-15"),
            (None, "No Id", "Delhi", "2023-01-01"),
        ],
        schemas.RAW_CUSTOMERS,
    )
    rows = clean_customers(raw).collect()

    assert len(rows) == 1
    row = rows[0]
    assert (row.customer_id, row.customer_name, row.city) == ("101", "Priya Patil", "Mumbai")
    assert (row.first_name, row.last_name) == ("Priya", "Patil")


def test_clean_products(spark):
    raw = spark.createDataFrame(
        [("p001", "Mouse", "electronics"), ("P001", "Mouse", "electronics"), ("P008", "Bottle", "home & kitchen")],
        schemas.RAW_PRODUCTS,
    )
    rows = {r.product_id: r.category for r in clean_products(raw).collect()}
    assert rows == {"P001": "Electronics", "P008": "Home & Kitchen"}
