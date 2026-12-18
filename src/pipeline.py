"""Run: python -m src.pipeline run --input data/sample_orders.csv --out out
Fix quarantined rows, then: python -m src.pipeline reprocess --input fixed.csv --out out
"""
import argparse
import json
import logging
from pathlib import Path

from pyspark.sql import SparkSession

from src.quality import reason_counts, validate

log = logging.getLogger("etl")


def get_spark(name: str = "orders-quality") -> SparkSession:
    return (SparkSession.builder.appName(name).master("local[2]")
            .config("spark.sql.ansi.enabled", "false")  # bad values become NULL, then get flagged
            .config("spark.ui.enabled", "false").getOrCreate())


def read_csv(spark, path):
    return spark.read.option("header", True).option("inferSchema", False).csv(str(path))


def run(spark, input_path, out_dir) -> dict:
    out = Path(out_dir)
    raw = read_csv(spark, input_path)
    clean, quarantine = validate(raw)
    clean.cache(); quarantine.cache()
    metrics = {"input_rows": raw.count(), "clean_rows": clean.count(),
               "quarantined_rows": quarantine.count(), "reject_reasons": reason_counts(quarantine)}
    clean.write.mode("overwrite").parquet(str(out / "clean"))
    quarantine.coalesce(1).write.mode("overwrite").option("header", True).csv(str(out / "quarantine"))
    out.mkdir(parents=True, exist_ok=True)
    (out / "metrics.json").write_text(json.dumps(metrics, indent=2))
    log.info("run complete %s", json.dumps(metrics))
    return metrics


def reprocess(spark, fixed_csv, out_dir) -> dict:
    """Re-validate corrected rows. Rows whose order_id is already in clean are rejected, so re-runs are safe."""
    out = Path(out_dir)
    fixed = read_csv(spark, fixed_csv)
    if "reject_reason" in fixed.columns:
        fixed = fixed.drop("reject_reason")
    clean_new, still_bad = validate(fixed)
    existing = spark.read.parquet(str(out / "clean"))
    ids = existing.select("order_id")
    already = clean_new.join(ids, "order_id", "left_semi").count()
    to_add = clean_new.join(ids, "order_id", "left_anti").select(*existing.columns).cache()
    added = to_add.count()  # materialize before appending to the path we just read
    to_add.write.mode("append").parquet(str(out / "clean"))
    still_bad.coalesce(1).write.mode("overwrite").option("header", True).csv(str(out / "quarantine_remaining"))
    metrics = {"added_to_clean": added, "already_processed": already,
               "still_quarantined": still_bad.count()}
    log.info("reprocess complete %s", json.dumps(metrics))
    return metrics


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("command", choices=["run", "reprocess"])
    p.add_argument("--input", required=True)
    p.add_argument("--out", default="out")
    a = p.parse_args()
    spark = get_spark()
    print(json.dumps((run if a.command == "run" else reprocess)(spark, a.input, a.out), indent=2))


if __name__ == "__main__":
    main()
