"""Lightweight data-quality checks run on silver tables before gold is built."""

from __future__ import annotations

import logging
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

log = logging.getLogger(__name__)


class DataQualityError(Exception):
    """Raised when one or more data-quality checks fail."""


@dataclass
class CheckResult:
    table: str
    check: str
    passed: bool
    details: str

    def __str__(self) -> str:
        status = "PASS" if self.passed else "FAIL"
        return f"[{status}] {self.table}.{self.check}: {self.details}"


def check_not_empty(df: DataFrame, table: str) -> CheckResult:
    rows = df.count()
    return CheckResult(table, "not_empty", rows > 0, f"{rows} rows")


def check_not_null(df: DataFrame, table: str, columns: list[str]) -> CheckResult:
    condition = None
    for c in columns:
        condition = F.col(c).isNull() if condition is None else condition | F.col(c).isNull()
    bad = df.filter(condition).count()
    return CheckResult(table, f"not_null({', '.join(columns)})", bad == 0, f"{bad} rows with nulls")


def check_unique(df: DataFrame, table: str, columns: list[str]) -> CheckResult:
    dupes = df.groupBy(*columns).count().filter(F.col("count") > 1).count()
    return CheckResult(table, f"unique({', '.join(columns)})", dupes == 0, f"{dupes} duplicate keys")


def check_quarantine_ratio(
    valid: DataFrame, quarantine: DataFrame, max_ratio: float
) -> CheckResult:
    good, bad = valid.count(), quarantine.count()
    total = good + bad
    ratio = bad / total if total else 0.0
    return CheckResult(
        "orders",
        "quarantine_ratio",
        ratio <= max_ratio,
        f"{bad}/{total} rows quarantined ({ratio:.1%}, limit {max_ratio:.0%})",
    )


def run_quality_checks(silver: dict[str, DataFrame], settings: dict) -> list[CheckResult]:
    orders, customers, products = silver["orders"], silver["customers"], silver["products"]
    return [
        check_not_empty(orders, "orders"),
        check_not_null(orders, "orders", ["order_id", "customer_id", "product_id", "order_date"]),
        check_unique(orders, "orders", ["order_id"]),
        check_unique(customers, "customers", ["customer_id"]),
        check_unique(products, "products", ["product_id"]),
        check_quarantine_ratio(
            orders, silver["quarantine_orders"], float(settings.get("max_quarantine_ratio", 0.2))
        ),
    ]


def enforce(results: list[CheckResult], fail_on_error: bool = True) -> None:
    for result in results:
        (log.info if result.passed else log.error)(str(result))
    failed = [r for r in results if not r.passed]
    if failed and fail_on_error:
        raise DataQualityError(f"{len(failed)} data-quality check(s) failed: " + "; ".join(map(str, failed)))
