"""Weighted mean, two ways: Σ(value · weight) / Σ weight over rows where both are present.

weighted_mean  custom aggregate (course requirement): a pandas grouped-aggregate UDF. Spark 3.5
               runs it in batch and streaming aggregations, but never in the same agg() as native
               aggregates (INVALID_PANDAS_UDF_PLACEMENT, also in batch). It therefore runs in its
               own aggregation (G3 per micro-batch, analytics jobs).
weighted_avg   the equivalent native expression, for aggregations that mix it with counts and sums
               (G1, G2).
"""
from __future__ import annotations

import pandas as pd
from pyspark.sql import Column, functions as F
from pyspark.sql.types import DoubleType


@F.pandas_udf(DoubleType())  # type object: no SparkSession needed at import time
def weighted_mean(values: pd.Series, weights: pd.Series) -> float:
    """Σ(value · weight) / Σ weight, ignoring rows where either is null; None if no weight."""
    ok = values.notna() & weights.notna()
    w = weights[ok].astype("float64")
    total = w.sum()
    return float((values[ok].astype("float64") * w).sum() / total) if total > 0 else None


def weighted_avg(value: str, weight: str) -> Column:
    """Native Σ(value · weight) / Σ weight over rows where both are present (null if no weight)."""
    both = F.col(value).isNotNull() & F.col(weight).isNotNull()
    num = F.sum(F.when(both, F.col(value) * F.col(weight)))
    den = F.sum(F.when(both, F.col(weight)))
    return F.when(den > 0, num / den)
