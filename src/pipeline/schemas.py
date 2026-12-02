"""Explicit raw schemas.

Raw files are read with every column as a string, so a single bad value never
breaks ingestion. Typing and validation happen in the silver layer.
"""

from pyspark.sql.types import StringType, StructField, StructType

ORDER_COLUMNS = [
    "order_id",
    "customer_id",
    "product_id",
    "order_date",
    "quantity",
    "unit_price",
    "status",
]
CUSTOMER_COLUMNS = ["customer_id", "customer_name", "city", "signup_date"]
PRODUCT_COLUMNS = ["product_id", "product_name", "category"]


def _all_strings(columns: list[str]) -> StructType:
    return StructType([StructField(c, StringType(), True) for c in columns])


RAW_ORDERS = _all_strings(ORDER_COLUMNS)
RAW_CUSTOMERS = _all_strings(CUSTOMER_COLUMNS)
RAW_PRODUCTS = _all_strings(PRODUCT_COLUMNS)
