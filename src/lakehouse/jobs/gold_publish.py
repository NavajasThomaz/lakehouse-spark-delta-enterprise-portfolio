from __future__ import annotations

import argparse
from time import perf_counter

from pyspark.sql import functions as F

from lakehouse.config import get_paths
from lakehouse.logging_utils import setup_logger
from lakehouse.spark import build_spark


def main(date: str) -> None:
    paths = get_paths()
    logger = setup_logger("gold_publish", log_file=paths.logs / "gold_publish.jsonl")
    spark = build_spark("lakehouse_gold_publish")
    t0 = perf_counter()

    customers = spark.read.format("delta").load(str(paths.silver / "customers"))
    tx = (
        spark.read.format("delta")
        .load(str(paths.silver / "transactions"))
        .filter(F.col("event_date") == date)
    )
    events = (
        spark.read.format("delta")
        .load(str(paths.silver / "events"))
        .filter(F.col("event_date") == date)
    )

    # dim_customer
    dim_customer = (
        customers.select(
            "customer_id",
            "country",
            F.to_date("signup_ts").alias("signup_date"),
            F.floor(F.datediff(F.current_date(), F.col("birth_date")) / 365.25).alias("age"),
        )
        .withColumn(
            "age_bucket",
            F.when(F.col("age") < 25, "18-24")
            .when(F.col("age") < 35, "25-34")
            .when(F.col("age") < 45, "35-44")
            .when(F.col("age") < 55, "45-54")
            .otherwise("55+"),
        )
        .drop("age")
    )

    # fct_transactions_daily
    fct_tx_daily = (
        tx.groupBy("event_date", "payment_method", "status")
        .agg(
            F.count("*").alias("tx_cnt"),
            F.sum(F.col("amount_usd")).alias("amount_usd_sum"),
        )
        .withColumnRenamed("event_date", "date")
    )

    # funnel daily (events + purchases)
    purchases = (
        tx.filter(F.col("status") == "approved")
        .groupBy("event_date")
        .agg(F.count("*").alias("purchases_cnt"))
        .withColumnRenamed("event_date", "date")
    )

    funnel = (
        events.groupBy("event_date", "event_type")
        .agg(F.count("*").alias("events_cnt"))
        .groupBy("event_date")
        .pivot("event_type", ["page_view", "add_to_cart", "checkout_start"])
        .sum("events_cnt")
        .na.fill(0)
        .withColumnRenamed("event_date", "date")
        .join(purchases, on="date", how="left")
        .na.fill(0)
    )

    # features_customer_30d (simple)
    tx_all = spark.read.format("delta").load(str(paths.silver / "transactions"))
    ev_all = spark.read.format("delta").load(str(paths.silver / "events"))

    ref_date = F.lit(date).cast("date")
    tx_30d = tx_all.filter(F.col("event_date").between(F.date_sub(ref_date, 29), ref_date))
    ev_30d = ev_all.filter(F.col("event_date").between(F.date_sub(ref_date, 29), ref_date))

    features = (
        tx_30d.groupBy("customer_id")
        .agg(
            F.sum(F.when(F.col("status") == "approved", 1).otherwise(0)).alias(
                "tx_approved_cnt_30d"
            ),
            F.sum(
                F.when(F.col("status") == "approved", F.col("amount_usd")).otherwise(F.lit(0))
            ).alias("tx_approved_amount_usd_30d"),
            (F.sum(F.when(F.col("status") == "declined", 1).otherwise(0)) / F.count("*")).alias(
                "tx_decline_rate_30d"
            ),
            F.max("event_date").alias("last_tx_date"),
        )
        .join(
            ev_30d.groupBy("customer_id").agg(
                F.count("*").alias("events_cnt_30d"),
                F.countDistinct("session_id").alias("sessions_cnt_30d"),
            ),
            on="customer_id",
            how="left",
        )
        .na.fill(0)
        .withColumn("feature_date", ref_date)
        .withColumn("days_since_last_tx", F.datediff(ref_date, F.col("last_tx_date")))
        .drop("last_tx_date")
    )

    # Write gold: overwrite partitions for 'date'/'feature_date' (idempotent)
    (
        dim_customer.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(paths.gold / "dim_customer"))
    )

    (
        fct_tx_daily.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"date = '{date}'")
        .save(str(paths.gold / "fct_transactions_daily"))
    )

    (
        funnel.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"date = '{date}'")
        .save(str(paths.gold / "fct_funnel_daily"))
    )

    (
        features.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"feature_date = '{date}'")
        .save(str(paths.gold / "features_customer_30d"))
    )

    elapsed = perf_counter() - t0
    logger.info(
        {
            "msg": "gold_publish_done",
            "date": date,
            "elapsed_sec": round(elapsed, 3),
            "gold_tables": [
                "dim_customer",
                "fct_transactions_daily",
                "fct_funnel_daily",
                "features_customer_30d",
            ],
        }
    )
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="YYYY-MM-DD")
    args = parser.parse_args()
    main(args.date)
