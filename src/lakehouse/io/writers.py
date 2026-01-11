from __future__ import annotations

from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


def write_delta_append(df: DataFrame, path: Path, partition_by: list[str] | None = None) -> None:
    writer = df.write.format("delta").mode("append")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(str(path))


def write_delta_overwrite_partitioned(
    df: DataFrame, path: Path, partition_cols: list[str]
) -> None:
    (
        df.write.format("delta")
        .mode("overwrite")
        .partitionBy(*partition_cols)
        .option("overwriteSchema", "true")
        .save(str(path))
    )


def merge_into_delta(
    spark: SparkSession,
    source_df: DataFrame,
    target_path: Path,
    merge_condition: str,
    update_all: bool = True,
    insert_all: bool = True,
) -> None:
    if DeltaTable.isDeltaTable(spark, str(target_path)):
        target = DeltaTable.forPath(spark, str(target_path))
        builder = target.alias("t").merge(source_df.alias("s"), merge_condition)
        if update_all:
            builder = builder.whenMatchedUpdateAll()
        if insert_all:
            builder = builder.whenNotMatchedInsertAll()
        builder.execute()
    else:
        source_df.write.format("delta").mode("overwrite").save(str(target_path))