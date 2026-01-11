from __future__ import annotations

import argparse
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F, types as T

from lakehouse.config import get_paths
from lakehouse.io.writers import write_delta_append
from lakehouse.logging_utils import setup_logger
from lakehouse.spark import build_spark


def add_ingestion_cols(df, ingestion_file: str):
    return (
        df.withColumn("ingestion_file", F.lit(ingestion_file))
        .withColumn("ingestion_ts", F.lit(datetime.now(timezone.utc).isoformat()))
        .withColumn("ingest_date", F.to_date(F.col("ingestion_ts")))
    )


def read_customers_csv(spark, path: Path):
    return (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(str(path))
    )


def read_transactions_parquet(spark, path: Path):
    return spark.read.parquet(str(path))


def read_events_jsonl(spark, path: Path):
    return spark.read.json(str(path))


def main(date: str) -> None:
    paths = get_paths()
    logger = setup_logger("bronze_ingest", log_file=paths.logs / "bronze_ingest.jsonl")
    spark = build_spark("lakehouse_bronze_ingest")

    base = paths.landing / "files"
    cust_file = base / "customers" / f"dt={date}" / "customers.csv"
    tx_file = base / "transactions" / f"dt={date}" / "transactions.parquet"
    ev_file = base / "events" / f"dt={date}" / "events.jsonl"

    logger.info({"msg": "reading landing files", "date": date})

    customers = add_ingestion_cols(read_customers_csv(spark, cust_file), str(cust_file))
    transactions = add_ingestion_cols(read_transactions_parquet(spark, tx_file), str(tx_file))
    events = add_ingestion_cols(read_events_jsonl(spark, ev_file), str(ev_file))

    # Bronze write (append), partition by ingest_date
    write_delta_append(customers, paths.bronze / "customers", partition_by=["ingest_date"])
    write_delta_append(transactions, paths.bronze / "transactions", partition_by=["ingest_date"])
    write_delta_append(events, paths.bronze / "events", partition_by=["ingest_date"])

    logger.info(
        {
            "msg": "bronze_ingest_done",
            "customers_rows": customers.count(),
            "transactions_rows": transactions.count(),
            "events_rows": events.count(),
        }
    )
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="YYYY-MM-DD")
    args = parser.parse_args()
    main(args.date)