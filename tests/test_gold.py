import datetime as dt
from decimal import Decimal

import pytest
from pyspark.sql.types import DateType, DecimalType, IntegerType, StringType, StructField, StructType

from pipeline.gold import category_revenue, customer_summary, daily_sales, top_customer_per_day

ORDER_SCHEMA = StructType(
    [
        StructField("order_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("product_id", StringType()),
        StructField("order_date", DateType()),
        StructField("quantity", IntegerType()),
        StructField("order_amount", DecimalType(12, 2)),
        StructField("status", StringType()),
    ]
)


def d(day: int) -> dt.date:
    return dt.date(2024, 1, day)


@pytest.fixture
def orders(spark):
    rows = [
        ("1", "101", "P1", d(1), 1, Decimal("100.00"), "completed"),
        ("2", "102", "P2", d(1), 1, Decimal("300.00"), "shipped"),
        ("3", "101", "P1", d(2), 2, Decimal("200.00"), "completed"),
        ("4", "102", "P2", d(2), 1, Decimal("999.00"), "cancelled"),  # not revenue
        ("5", "103", "P1", d(9), 1, Decimal("700.00"), "completed"),  # gap of 7 days
    ]
    return spark.createDataFrame(rows, ORDER_SCHEMA)


def test_daily_sales_rolling_average_respects_date_gaps(orders):
    rows = {r.order_date: r for r in daily_sales(orders).collect()}

    assert rows[d(1)].total_revenue == Decimal("400.00")
    assert rows[d(1)].order_count == 2
    assert rows[d(2)].total_revenue == Decimal("200.00")  # cancelled order excluded
    assert rows[d(2)].rolling_7d_avg_revenue == Decimal("300.00")  # avg(400, 200)
    # Jan 9 window is Jan 3..9, so Jan 1 and 2 must not be included.
    assert rows[d(9)].rolling_7d_avg_revenue == Decimal("700.00")


def test_top_customer_per_day(orders):
    rows = [(r.order_date, r.customer_id) for r in top_customer_per_day(orders).collect()]
    assert rows == [(d(1), "102"), (d(2), "101"), (d(9), "103")]


def test_customer_summary_segments_and_inactive_customers(spark, orders):
    customers = spark.createDataFrame(
        [("101", "Amit", "Pune"), ("102", "Priya", "Pune"), ("104", "Neha", "Mumbai")],
        ["customer_id", "customer_name", "city"],
    )
    rows = {r.customer_id: r for r in customer_summary(orders, customers).collect()}

    assert rows["101"].total_spent == Decimal("300.00")
    assert rows["101"].total_orders == 2
    assert rows["101"].segment == "Bronze"
    assert rows["104"].segment == "Inactive"
    assert rows["104"].total_orders == 0
    # 101 and 102 both spent 300 in Pune -> tie for rank 1.
    assert rows["101"].rank_in_city == rows["102"].rank_in_city == 1


def test_category_revenue_share(spark, orders):
    products = spark.createDataFrame(
        [("P1", "Mouse", "Electronics"), ("P2", "Chair", "Furniture")],
        ["product_id", "product_name", "category"],
    )
    rows = {r.category: r for r in category_revenue(orders, products).collect()}

    assert rows["Electronics"].total_revenue == Decimal("1000.00")
    assert rows["Furniture"].total_revenue == Decimal("300.00")
    assert float(rows["Electronics"].revenue_share_pct) == pytest.approx(76.92)
