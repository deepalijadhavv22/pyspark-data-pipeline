# PySpark Data Pipeline: Bronze → Silver → Gold

[![CI](https://github.com/deepalijadhavv22/pyspark-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/deepalijadhavv22/pyspark-data-pipeline/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11-blue)
![PySpark](https://img.shields.io/badge/pyspark-3.5-orange)

A batch ETL pipeline in **PySpark** built on the **medallion architecture**. It ingests messy e-commerce data (orders, customers, products), cleans and validates it, quarantines bad records with a reason, runs data-quality checks, and publishes business-ready aggregates.

The sample data is deliberately dirty: duplicates, leading zeros, mixed date formats, bad numbers, unknown customers and products. That way every cleaning rule is exercised, and the tests prove each one.

## Architecture

```mermaid
flowchart LR
    subgraph Raw
        A1[orders.csv]
        A2[customers.csv]
        A3[products.json]
    end
    subgraph Bronze["Bronze (raw, all strings)"]
        B[Parquet + ingestion metadata]
    end
    subgraph Silver["Silver (clean, typed)"]
        S1[orders<br/>partitioned by date]
        S2[customers]
        S3[products]
        Q[quarantine<br/>bad rows + reason]
    end
    DQ{Data quality<br/>checks}
    subgraph Gold["Gold (business aggregates)"]
        G1[daily_sales]
        G2[customer_summary]
        G3[category_revenue]
        G4[top_customer_per_day]
    end
    A1 & A2 & A3 --> B --> S1 & S2 & S3
    B --> Q
    S1 & S2 & S3 --> DQ --> G1 & G2 & G3 & G4
```

| Layer | What happens |
|---|---|
| **Bronze** | Raw files are read with an explicit all-string schema, so one bad value never breaks ingestion. `_ingested_at` and `_source_file` columns are added. |
| **Silver** | Trim and normalise values, strip leading zeros from IDs, parse three date formats, cast types, validate business rules, de-duplicate, and drop orphan rows. Failing rows go to **quarantine** with `_dq_reason` and the original `_raw_record`. |
| **Quality gate** | Not-null, uniqueness, non-empty and quarantine-ratio checks. If a check fails, the run stops before gold is built. |
| **Gold** | Aggregates for reporting, written as Parquet and CSV. |

## Data cleaning and validation rules

| Problem in raw data | Example | Handling |
|---|---|---|
| Leading zeros in IDs | `001025` | `regexp_replace(^0+(?=.))` → `1025` |
| Mixed date formats | `2024-01-05`, `05-01-2024`, `05/01/2024` | Format picked by pattern, then `to_date` |
| Invalid date | `2024-13-45` | Quarantined: `invalid_order_date` |
| Inconsistent case and spaces | `" SHIPPED "`, `p006` | `trim` + `lower` / `upper` |
| Non-numeric or negative values | `abc`, `-2` | Quarantined: `invalid_unit_price`, `invalid_quantity` |
| Unknown status | `lost` | Quarantined: `invalid_status` |
| Missing keys | empty `customer_id` | Quarantined: `missing_customer_id` |
| Duplicate orders | `1001` twice | `row_number()` keeps one, the rest: `duplicate_order_id` |
| Orphan records | customer `999`, product `P999` | `left_anti` join → `unknown_customer` / `unknown_product` |
| Full names | `Amit Kumar Sharma` | Split into first / middle / last name |

## Gold tables

| Table | Description | Key techniques |
|---|---|---|
| `daily_sales` | Revenue, orders, unique customers, AOV, and a **7-day rolling average** per day | `rangeBetween(-6, 0)` over day number, so gaps between dates are handled correctly |
| `customer_summary` | Lifetime spend, order count, first/last order, segment (Gold/Silver/Bronze/Inactive), **rank within city** | `left` join, `dense_rank()` |
| `category_revenue` | Revenue, units and **% share** per category | Broadcast join, window over the whole dataset |
| `top_customer_per_day` | Customer with the highest spend each day (ties kept) | `rank()` partitioned by date |

## Performance practices used

- **Broadcast joins** for small dimension tables (no shuffle of the large fact table)
- **Adaptive Query Execution**: runtime partition coalescing and skew-join handling
- **Partitioned output**: silver orders are partitioned by `order_date`, so date filters skip unneeded files
- **Dynamic partition overwrite**: re-runs replace only the partitions they write
- **Explicit schemas** instead of `inferSchema` (no extra pass over the data)
- **Lineage cut**: each layer is read back from storage, so the next layer starts from a short plan

## Project structure

```
├── config/pipeline.yaml      # paths, Spark conf, quality thresholds
├── data/raw/                 # sample input (deliberately messy)
├── src/pipeline/
│   ├── main.py               # entry point: bronze → silver → checks → gold
│   ├── bronze.py
│   ├── silver.py             # cleaning, validation, quarantine
│   ├── gold.py               # aggregates
│   ├── quality.py            # data-quality checks
│   ├── schemas.py
│   ├── config.py
│   └── spark_session.py
├── tests/                    # pytest unit and end-to-end tests
├── Dockerfile
└── .github/workflows/ci.yml  # runs the tests and the pipeline on every push
```

## How to run

**Requirements:** Python 3.9+ and Java 17 (or 11).

```bash
pip install -r requirements-dev.txt

# run the pipeline
PYTHONPATH=src python -m pipeline.main --config config/pipeline.yaml

# run the tests
pytest -v
```

Output is written to `output/`. Open `output/gold/csv/` to see the results.

**On Windows**, Spark needs Hadoop's `winutils.exe` to write files. The easiest options are WSL or Docker:

```bash
docker build -t pyspark-pipeline .
docker run --rm pyspark-pipeline            # runs the pipeline
docker run --rm pyspark-pipeline pytest -v  # runs the tests
```

**On a cluster** (EMR, Databricks, YARN): set `spark.master` to `null` in the config, point `paths` at S3 or DBFS, and submit:

```bash
(cd src && zip -r ../pipeline.zip pipeline)
spark-submit --py-files pipeline.zip src/pipeline/main.py --config config/pipeline.yaml
```

## Tech stack

PySpark 3.5 · Spark SQL · Parquet · pytest · GitHub Actions · Docker
