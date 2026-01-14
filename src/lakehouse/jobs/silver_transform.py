from __future__ import annotations

import argparse
import json
from pathlib import Path
from time import perf_counter

import requests
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from lakehouse.config import get_paths
from lakehouse.io.writers import merge_into_delta
from lakehouse.logging_utils import setup_logger
from lakehouse.quality.checks import check_not_null, check_rowcount_positive, check_unique
from lakehouse.spark import build_spark


def load_fx_rates(date: str, reference_dir: Path) -> dict[str, float]:
    """
    Tries public API; falls back to local mock json.
    Normalizes to USD base with rates for USD/BRL/EUR.
    """
    url = "https://open.er-api.com/v6/latest/USD"
    try:
        r = requests.get(url, timeout=10)
        r.raise_for_status()
        payload = r.json()
        rates = payload.get("rates", {})
        # pick subset for reproducibility
        return {"USD": 1.0, "BRL": float(rates["BRL"]), "EUR": float(rates["EUR"])}
    except Exception:
        mock = json.loads((reference_dir / "fx_rates_mock.json").read_text(encoding="utf-8"))
        return {k: float(v) for k, v in mock["rates"].items()}


def main(date: str) -> None:
    paths = get_paths()
    logger = setup_logger("silver_transform", log_file=paths.logs / "silver_transform.jsonl")
    spark = build_spark("lakehouse_silver_transform")
    t0 = perf_counter()

    # Read bronze (optionally filter by ingest_date for incremental)
    customers_b = (
        spark.read.format("delta")
        .load(str(paths.bronze / "customers"))
        .filter(F.col("ingest_date") == F.to_date(F.lit(date)))
    )
    tx_b = (
        spark.read.format("delta")
        .load(str(paths.bronze / "transactions"))
        .filter(F.col("ingest_date") == F.to_date(F.lit(date)))
    )
    ev_b = (
        spark.read.format("delta")
        .load(str(paths.bronze / "events"))
        .filter(F.col("ingest_date") == F.to_date(F.lit(date)))
    )

    # Customers: typing + dedupe latest by ingestion_ts
    customers = customers_b.select(
        "customer_id",
        "full_name",
        "email",
        "country",
        F.to_timestamp("signup_ts").alias("signup_ts"),
        F.to_date("birth_date").alias("birth_date"),
        F.to_timestamp("ingestion_ts").alias("ingestion_ts"),
    ).withColumn("country", F.upper(F.col("country")))

    w_c = Window.partitionBy("customer_id").orderBy(F.col("ingestion_ts").desc())
    customers = (
        customers.withColumn("rn", F.row_number().over(w_c)).filter(F.col("rn") == 1).drop("rn")
    )

    # Transactions: typing + CDC latest by updated_at
    fx = load_fx_rates(date, paths.reference)
    fx_df = spark.createDataFrame([(k, v) for k, v in fx.items()], ["currency", "rate_to_usd"])

    tx = (
        tx_b.select(
            "transaction_id",
            "customer_id",
            F.to_timestamp("event_ts").alias("event_ts"),
            F.col("amount").cast(T.DecimalType(18, 2)).alias("amount"),
            F.upper(F.col("currency")).alias("currency"),
            "payment_method",
            F.lower(F.col("status")).alias("status"),
            "merchant_id",
            F.to_timestamp("updated_at").alias("updated_at"),
        )
        .join(fx_df, on="currency", how="left")
        .withColumn(
            "amount_usd", (F.col("amount") / F.col("rate_to_usd")).cast(T.DecimalType(18, 2))
        )
        .withColumn("event_date", F.to_date("event_ts"))
        .drop("rate_to_usd")
    )

    w_t = Window.partitionBy("transaction_id").orderBy(F.col("updated_at").desc_nulls_last())
    tx_latest = tx.withColumn("rn", F.row_number().over(w_t)).filter(F.col("rn") == 1).drop("rn")

    # Events: normalize + derive date
    events = ev_b.select(
        "event_id",
        "customer_id",
        "session_id",
        F.to_timestamp("event_ts").alias("event_ts"),
        F.lower(F.col("event_type")).alias("event_type"),
        "page",
        F.lower(F.col("device_type")).alias("device_type"),
    ).withColumn("event_date", F.to_date("event_ts"))

    # Data quality checks (silver inputs)
    checks = []
    checks.append(check_rowcount_positive(customers, "customers_non_empty"))
    checks.append(check_unique(customers, ["customer_id"], "customers_pk_unique"))
    checks.append(check_not_null(customers, ["customer_id", "signup_ts"], "customers_not_null"))

    checks.append(check_rowcount_positive(tx_latest, "transactions_non_empty"))
    checks.append(check_unique(tx_latest, ["transaction_id"], "transactions_pk_unique"))
    checks.append(
        check_not_null(
            tx_latest, ["transaction_id", "customer_id", "event_ts"], "transactions_not_null"
        )
    )

    checks.append(check_rowcount_positive(events, "events_non_empty"))
    checks.append(check_unique(events, ["event_id"], "events_pk_unique"))
    checks.append(check_not_null(events, ["event_id", "event_ts"], "events_not_null"))

    failed = [c for c in checks if not c.passed]
    logger.info({"msg": "data_quality_results", "results": [c.__dict__ for c in checks]})
    if failed:
        raise RuntimeError(f"Data quality failed: {[f.name for f in failed]}")

    # Write customers: small dimension, merge by customer_id (idempotent)
    merge_into_delta(
        spark,
        customers,
        paths.silver / "customers",
        merge_condition="t.customer_id = s.customer_id",
    )

    # Write transactions: CDC merge by transaction_id, partitioned by event_date (delta will keep partitions)
    merge_into_delta(
        spark,
        tx_latest,
        paths.silver / "transactions",
        merge_condition="t.transaction_id = s.transaction_id",
    )

    # Write events: merge by event_id (or append + dedupe later; here merge)
    merge_into_delta(
        spark,
        events,
        paths.silver / "events",
        merge_condition="t.event_id = s.event_id",
    )

    elapsed = perf_counter() - t0
    logger.info({"msg": "silver_transform_done", "elapsed_sec": round(elapsed, 3)})
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="YYYY-MM-DD")
    args = parser.parse_args()
    main(args.date)
