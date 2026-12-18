import csv
import json
from pathlib import Path

import pytest

from src.pipeline import get_spark, reprocess, run
from src.quality import SchemaError, validate

SAMPLE = Path(__file__).resolve().parent.parent / "data" / "sample_orders.csv"


@pytest.fixture(scope="module")
def spark():
    s = get_spark("tests")
    yield s
    s.stop()


def test_validation_splits_clean_and_quarantine(spark):
    raw = spark.read.option("header", True).csv(str(SAMPLE))
    clean, bad = validate(raw)
    assert clean.count() == 13
    reasons = {r["order_id"] or "": r["reject_reason"] for r in bad.collect()}
    assert reasons[""] == "missing_order_id"
    assert reasons["1012"] == "missing_customer_id"
    assert reasons["1013"] == "invalid_date"
    assert reasons["1014"] == "invalid_amount"
    assert reasons["1015"] == "invalid_amount"
    assert reasons["1016"] == "invalid_date"
    assert reasons["1002"] == "duplicate_order_id"   # first occurrence stays clean


def test_missing_column_raises(spark):
    df = spark.createDataFrame([("1", "C1")], ["order_id", "customer_id"])
    with pytest.raises(SchemaError):
        validate(df)


def test_run_writes_outputs_and_metrics(spark, tmp_path):
    m = run(spark, SAMPLE, tmp_path)
    assert (m["input_rows"], m["clean_rows"], m["quarantined_rows"]) == (20, 13, 7)
    assert json.loads((tmp_path / "metrics.json").read_text())["quarantined_rows"] == 7
    assert spark.read.parquet(str(tmp_path / "clean")).count() == 13


def test_reprocess_is_safe_to_rerun(spark, tmp_path):
    run(spark, SAMPLE, tmp_path)
    fixed = tmp_path / "fixed.csv"
    with open(fixed, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["order_id", "customer_id", "order_date", "amount", "region"])
        w.writerow(["1012", "C08", "2026-01-11", "39.99", "west"])    # corrected
        w.writerow(["1002", "C02", "2026-01-05", "120.00", "west"])   # already processed
        w.writerow(["1015", "C11", "2026-01-12", "abc", "west"])      # still bad
    first = reprocess(spark, fixed, tmp_path)
    assert first == {"added_to_clean": 1, "already_processed": 1, "still_quarantined": 1}
    second = reprocess(spark, fixed, tmp_path)
    assert second["added_to_clean"] == 0                              # no double insert
    assert spark.read.parquet(str(tmp_path / "clean")).count() == 14
