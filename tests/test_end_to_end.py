"""Runs the full pipeline on the sample data in data/raw, writing to a temp folder."""

from pipeline.config import load_config
from pipeline.main import run


def test_pipeline_on_sample_data(spark, tmp_path):
    cfg = load_config("config/pipeline.yaml")
    for layer in ("bronze", "silver", "quarantine", "gold"):
        cfg["paths"][layer] = str(tmp_path / layer)

    gold = run(cfg, spark=spark)

    silver_orders = spark.read.parquet(str(tmp_path / "silver" / "orders"))
    quarantine = spark.read.parquet(str(tmp_path / "quarantine" / "orders"))
    customers = spark.read.parquet(str(tmp_path / "silver" / "customers"))
    products = spark.read.parquet(str(tmp_path / "silver" / "products"))

    # 33 raw orders: 25 clean, 8 quarantined (one per kind of problem in the sample file).
    assert silver_orders.count() == 25
    assert quarantine.count() == 8
    assert {r._dq_reason for r in quarantine.collect()} == {
        "duplicate_order_id",
        "unknown_customer",
        "unknown_product",
        "invalid_quantity",
        "invalid_order_date",
        "missing_customer_id",
        "invalid_unit_price",
        "invalid_status",
    }
    assert customers.count() == 10
    assert products.count() == 8

    # Leading zeros were stripped, so order 001025 is stored as 1025.
    assert silver_orders.filter("order_id = '1025'").count() == 1

    assert set(gold) == {"daily_sales", "customer_summary", "category_revenue", "top_customer_per_day"}
    assert gold["daily_sales"].count() == 10  # Jan 1..10 have revenue
    assert (tmp_path / "gold" / "csv" / "daily_sales").exists()
