import pytest

from pipeline.spark_session import get_spark


@pytest.fixture(scope="session")
def spark():
    session = get_spark(
        app_name="pipeline-tests",
        master="local[2]",
        extra_conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"},
    )
    yield session
    session.stop()
