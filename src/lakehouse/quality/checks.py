from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from pyspark.sql import DataFrame, functions as F


@dataclass(frozen=True)
class CheckResult:
    name: str
    passed: bool
    details: str


def check_not_null(df: DataFrame, cols: Iterable[str], name: str) -> CheckResult:
    cond = None
    for c in cols:
        ccond = F.col(c).isNotNull()
        cond = ccond if cond is None else (cond & ccond)
    bad = df.filter(~cond).count()
    return CheckResult(name=name, passed=(bad == 0), details=f"null_rows={bad}")


def check_unique(df: DataFrame, keys: list[str], name: str) -> CheckResult:
    dup = (
        df.groupBy(*[F.col(k) for k in keys])
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    return CheckResult(name=name, passed=(dup == 0), details=f"duplicate_groups={dup}")


def check_rowcount_positive(df: DataFrame, name: str) -> CheckResult:
    cnt = df.count()
    return CheckResult(name=name, passed=(cnt > 0), details=f"rowcount={cnt}")