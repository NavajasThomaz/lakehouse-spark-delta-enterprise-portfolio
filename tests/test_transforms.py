from pyspark.sql import Row, Window
from pyspark.sql import functions as F

from lakehouse.spark import build_spark


def test_cdc_latest_wins():
    spark = build_spark("test_cdc")
    df = spark.createDataFrame(
        [
            Row(transaction_id="t1", updated_at="2026-01-01T10:00:00", amount=10),
            Row(transaction_id="t1", updated_at="2026-01-01T12:00:00", amount=20),
        ]
    ).withColumn("updated_at", F.to_timestamp("updated_at"))

    w = Window.partitionBy("transaction_id").orderBy(F.col("updated_at").desc())
    latest = df.withColumn("rn", F.row_number().over(w)).filter(F.col("rn") == 1).drop("rn")
    row = latest.collect()[0]
    assert row["amount"] == 20
    spark.stop()
