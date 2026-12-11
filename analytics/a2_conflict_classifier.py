"""A2: conflict classifier (batch, on demand). The course's MLlib requirement.

    docker compose run --rm spark-analytics a2

Question: can the context of a news event (who is involved, where, which outlet reported it, and
how negative the coverage is) predict whether the event is a conflict (QuadClass 3-4)?

Model: an MLlib Pipeline (StringIndexer -> OneHotEncoder -> VectorAssembler -> LogisticRegression)
trained on silver.events.

Design choices:
- **No label leakage.** is_conflict is defined by QuadClass, which is defined by the CAMEO event
  code. So the event codes, QuadClass, is_material, the labels and the Goldstein score (fixed per
  event code) are NOT features.
- **Split by time, not at random.** One article yields ~3.5 events sharing tone and source; a
  random split would put sibling events on both sides and overstate the score. The model trains
  on the earliest 80% of the publication time range and is tested on the latest 20%, as it would
  be used.
- **Source domain:** the top 200 registered domains of the training data (the Silver UDF's output),
  every other domain as "other".
- **Baseline:** always predicting "no conflict". The model is useful only if it beats that.

Output: lakehouse.analytics.model_metrics (one row per run, appended), and its ClickHouse copy
for the analytics dashboard when CLICKHOUSE_HOST is set. The model itself is not saved: nothing
uses it.
"""
from __future__ import annotations

import argparse
import logging
import sys
import time
import uuid
from datetime import datetime, timezone

import pandas as pd
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType, TimestampType

from analytics.common import NAMESPACE, write_table
from streaming.common import setup_logging
from streaming.serving import ClickHouseConfig, insert

log = logging.getLogger("a2")

SILVER_EVENTS = "lakehouse.silver.events"
TOP_DOMAINS = 200
TEST_FRACTION = 0.2
NONE = "none"   # value for a missing category (e.g. no second actor)

# Categorical features: who, where, which feed and outlet.
CATEGORICAL = ["actor1_type1_code", "actor2_type1_code", "actor1_country_iso3", "actor2_country_iso3",
               "action_geo_country_iso3", "source_set", "domain"]
# Numeric features: coverage and tone, and simple flags.
NUMERIC = ["avg_tone", "log_articles", "num_sources", "is_root_event", "is_dyadic", "is_cross_border"]

METRICS_SCHEMA = StructType([
    StructField("run_id", StringType()), StructField("run_at", TimestampType()),
    StructField("model", StringType()), StructField("features", StringType()),
    StructField("train_rows", LongType()), StructField("test_rows", LongType()),
    StructField("test_from", TimestampType()),
    StructField("conflict_share_test", DoubleType()), StructField("baseline_accuracy", DoubleType()),
    StructField("accuracy", DoubleType()), StructField("auc", DoubleType()),
    StructField("precision", DoubleType()), StructField("recall", DoubleType()), StructField("f1", DoubleType()),
    StructField("seconds_train", DoubleType()),
])


# ---------------------------------------------------------------------------
# Features and split (unit-tested)
# ---------------------------------------------------------------------------

def model_input(events: DataFrame) -> DataFrame:
    """Label and raw features from silver.events: missing categories become "none", missing numbers 0.
    Article counts are heavily skewed (median 4, max 375), so they enter as log(1 + articles)."""
    cat = [F.coalesce(F.col(c), F.lit(NONE)).alias(c) for c in CATEGORICAL if c not in ("source_set", "domain")]
    return events.select(
        "dateadded_ts",
        F.col("is_conflict").cast("double").alias("label"),
        *cat,
        F.col("_source_set").alias("source_set"),
        F.coalesce(F.col("registered_domain"), F.lit(NONE)).alias("registered_domain"),
        F.col("avg_tone").cast("double").alias("avg_tone"),
        F.log1p(F.coalesce(F.col("num_articles"), F.lit(0))).alias("log_articles"),
        F.coalesce(F.col("num_sources"), F.lit(0)).cast("double").alias("num_sources"),
        *[F.coalesce(F.col(b), F.lit(False)).cast("double").alias(b) for b in ("is_root_event", "is_dyadic", "is_cross_border")],
    )


def time_split(df: DataFrame, test_fraction: float = TEST_FRACTION):
    """Train on the earliest (1 - test_fraction) of the publication times, test on the rest.
    Returns (train, test, first test timestamp). GDELT publishes in 15-minute batches, so the cut
    falls between whole batches."""
    seconds = F.unix_timestamp("dateadded_ts")
    # cut = the time by which (1 - test_fraction) of the events were published; it belongs to the
    # training side, so the test data starts at the first batch strictly after it.
    cut = df.select(F.percentile_approx(seconds, 1 - test_fraction).alias("c")).first()["c"]
    test_from = df.filter(seconds > cut).select(F.min("dateadded_ts")).first()[0]
    if test_from is None:   # all events in one batch: no later data to test on
        return df, df.limit(0), None
    return df.filter(F.col("dateadded_ts") < F.lit(test_from)), df.filter(F.col("dateadded_ts") >= F.lit(test_from)), test_from


def top_domains(train: DataFrame, n: int = TOP_DOMAINS) -> list[str]:
    """The n most frequent registered domains in the training data."""
    rows = train.filter(F.col("registered_domain") != NONE).groupBy("registered_domain").count() \
        .orderBy(F.desc("count"), "registered_domain").limit(n).collect()
    return [r[0] for r in rows]


def with_domain(df: DataFrame, domains: list[str]) -> DataFrame:
    """domain = the registered domain if it is one of the top domains, else "other"."""
    return df.withColumn("domain", F.when(F.col("registered_domain").isin(domains), F.col("registered_domain"))
                         .otherwise(F.lit("other")))


def build_pipeline() -> Pipeline:
    """StringIndexer per category (unseen values in the test data get their own index), one-hot
    encoding, all features in one vector, logistic regression."""
    idx = [c + "_idx" for c in CATEGORICAL]
    vec = [c + "_vec" for c in CATEGORICAL]
    return Pipeline(stages=[
        StringIndexer(inputCols=CATEGORICAL, outputCols=idx, handleInvalid="keep"),
        OneHotEncoder(inputCols=idx, outputCols=vec, handleInvalid="keep"),
        VectorAssembler(inputCols=vec + NUMERIC, outputCol="features"),
        LogisticRegression(featuresCol="features", labelCol="label", maxIter=50, regParam=0.01),
    ])


def evaluate(predictions: DataFrame) -> dict:
    """Accuracy, AUC, and precision / recall / F1 for the conflict class, plus the baseline accuracy
    of always predicting the majority class."""
    c = predictions.select(
        F.count("*").alias("n"),
        F.sum("label").alias("pos"),
        F.sum(F.when((F.col("label") == 1) & (F.col("prediction") == 1), 1).otherwise(0)).alias("tp"),
        F.sum(F.when((F.col("label") == 0) & (F.col("prediction") == 1), 1).otherwise(0)).alias("fp"),
        F.sum(F.when(F.col("label") == F.col("prediction"), 1).otherwise(0)).alias("correct"),
    ).first()
    n, pos, tp, fp = c["n"], c["pos"] or 0, c["tp"] or 0, c["fp"] or 0
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / pos if pos else 0.0
    share = pos / n if n else 0.0
    return {
        "conflict_share_test": share,
        "baseline_accuracy": max(share, 1 - share),
        "accuracy": c["correct"] / n if n else 0.0,
        "auc": BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC").evaluate(predictions),
        "precision": precision, "recall": recall,
        "f1": 2 * precision * recall / (precision + recall) if precision + recall else 0.0,
    }


# ---------------------------------------------------------------------------
# Job
# ---------------------------------------------------------------------------

def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.parse_args(argv)
    setup_logging()

    spark = SparkSession.builder.appName("gnip-a2-conflict-classifier").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    if not spark.catalog.tableExists(SILVER_EVENTS):
        log.error("%s is missing: run the pipeline first", SILVER_EVENTS)
        return 1

    data = model_input(spark.table(SILVER_EVENTS)).cache()
    train, test, test_from = time_split(data)
    domains = top_domains(train)
    train, test = with_domain(train, domains).cache(), with_domain(test, domains)
    n_train, n_test = train.count(), test.count()
    log.info("train %d rows (before %s), test %d rows; %d top domains", n_train, test_from, n_test, len(domains))
    if n_train == 0 or n_test == 0:
        log.error("not enough data to split by time")
        return 1

    t0 = time.perf_counter()
    model = build_pipeline().fit(train)
    seconds = round(time.perf_counter() - t0, 3)
    metrics = evaluate(model.transform(test))
    log.info("logistic regression: accuracy %.3f (baseline %.3f), AUC %.3f, precision %.3f, recall %.3f, F1 %.3f",
             metrics["accuracy"], metrics["baseline_accuracy"], metrics["auc"], metrics["precision"],
             metrics["recall"], metrics["f1"])

    row = {"run_id": uuid.uuid4().hex[:12], "run_at": datetime.now(timezone.utc).replace(tzinfo=None),
           "model": "logistic regression", "features": ", ".join(CATEGORICAL + NUMERIC),
           "train_rows": n_train, "test_rows": n_test, "test_from": test_from, "seconds_train": seconds, **metrics}
    write_table(spark, spark.createDataFrame([row], METRICS_SCHEMA), f"{NAMESPACE}.model_metrics", replace=False)
    serving = ClickHouseConfig.from_env()
    if serving:
        insert(serving, "analytics_model_metrics", pd.DataFrame([row], columns=[f.name for f in METRICS_SCHEMA.fields]), [])
        log.info("ClickHouse: model metrics (run_id=%s)", row["run_id"])
    else:
        log.warning("CLICKHOUSE_HOST not set: results are in Iceberg only (no analytics dashboard)")
    log.info("A2 done: run_id=%s -> %s.model_metrics", row["run_id"], NAMESPACE)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
