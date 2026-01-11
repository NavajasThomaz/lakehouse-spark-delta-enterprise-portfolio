from pyspark.sql import Row

from lakehouse.quality.checks import check_not_null, check_unique
from lakehouse.spark import build_spark


def test_check_unique_passes():
    spark = build_spark("test_unique")
    df = spark.createDataFrame([Row(id=1), Row(id=2)])
    res = check_unique(df, ["id"], "pk_unique")
    assert res.passed is True
    spark.stop()


def test_check_unique_fails():
    spark = build_spark("test_unique_fail")
    df = spark.createDataFrame([Row(id=1), Row(id=1)])
    res = check_unique(df, ["id"], "pk_unique")
    assert res.passed is False
    spark.stop()


def test_check_not_null():
    spark = build_spark("test_not_null")
    df = spark.createDataFrame([Row(id=1, x="a"), Row(id=2, x=None)])
    res = check_not_null(df, ["x"], "x_not_null")
    assert res.passed is False
    spark.stop()
