"""Pipeline entry point.

    python -m pipeline.main --config config/pipeline.yaml
"""

from __future__ import annotations

import argparse
import logging
import sys
import time

from pyspark.sql import SparkSession

from pipeline.bronze import run_bronze
from pipeline.config import load_config
from pipeline.gold import run_gold
from pipeline.quality import enforce, run_quality_checks
from pipeline.silver import run_silver
from pipeline.spark_session import get_spark

log = logging.getLogger("pipeline")


def run(cfg: dict, spark: SparkSession | None = None) -> dict:
    """Run bronze -> silver -> quality checks -> gold. Returns the gold tables."""
    owns_spark = spark is None
    if owns_spark:
        spark_cfg = cfg.get("spark", {})
        spark = get_spark(
            app_name=spark_cfg.get("app_name", "pyspark-data-pipeline"),
            master=spark_cfg.get("master", "local[*]"),
            extra_conf=spark_cfg.get("conf"),
        )

    started = time.time()
    try:
        paths = cfg["paths"]
        bronze = run_bronze(spark, paths)
        silver = run_silver(spark, bronze, paths)

        quality = cfg.get("quality", {})
        enforce(run_quality_checks(silver, quality), quality.get("fail_on_error", True))

        gold = run_gold(silver, paths)
        log.info("Pipeline finished in %.1fs. Gold output: %s", time.time() - started, paths["gold"])
        return gold
    finally:
        if owns_spark:
            spark.stop()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the PySpark medallion pipeline.")
    parser.add_argument("--config", default="config/pipeline.yaml", help="Path to the YAML config")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s"
    )
    run(load_config(args.config))
    return 0


if __name__ == "__main__":
    sys.exit(main())
