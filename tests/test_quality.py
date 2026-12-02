import pytest

from pipeline.quality import (
    CheckResult,
    DataQualityError,
    check_not_null,
    check_quarantine_ratio,
    check_unique,
    enforce,
)


def test_check_unique_detects_duplicates(spark):
    df = spark.createDataFrame([("1",), ("1",), ("2",)], ["id"])
    result = check_unique(df, "t", ["id"])
    assert not result.passed
    assert "1 duplicate" in result.details


def test_check_not_null(spark):
    df = spark.createDataFrame([("1", "a"), ("2", None)], "id string, name string")
    assert check_not_null(df, "t", ["id"]).passed
    assert not check_not_null(df, "t", ["id", "name"]).passed


def test_quarantine_ratio(spark):
    valid = spark.createDataFrame([(i,) for i in range(8)], "id int")
    bad = spark.createDataFrame([(i,) for i in range(2)], "id int")
    assert check_quarantine_ratio(valid, bad, 0.3).passed
    assert not check_quarantine_ratio(valid, bad, 0.1).passed


def test_enforce_raises_only_when_configured():
    results = [CheckResult("t", "c", False, "broken")]
    with pytest.raises(DataQualityError):
        enforce(results, fail_on_error=True)
    enforce(results, fail_on_error=False)  # logs, does not raise
