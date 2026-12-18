"""Data-quality rules. Every row is either clean or quarantined with the reasons why."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

EXPECTED_COLUMNS = ["order_id", "customer_id", "order_date", "amount"]


class SchemaError(ValueError):
    pass


def check_schema(df: DataFrame) -> None:
    missing = [c for c in EXPECTED_COLUMNS if c not in df.columns]
    if missing:
        raise SchemaError(f"missing required columns: {missing}")


def _blank(col: str):
    return F.col(col).isNull() | (F.trim(F.col(col)) == "")


def validate(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return (clean, quarantine). Quarantine rows carry a `reject_reason` column."""
    check_schema(df)
    base = df.columns
    parsed = (df
              .withColumn("_date", F.to_date("order_date", "yyyy-MM-dd"))
              .withColumn("_amount", F.col("amount").cast("double")))
    first_seen = Window.partitionBy("order_id").orderBy(F.monotonically_increasing_id())
    parsed = parsed.withColumn("_rn", F.row_number().over(first_seen))
    checks = F.array(
        F.when(_blank("order_id"), F.lit("missing_order_id")),
        F.when(_blank("customer_id"), F.lit("missing_customer_id")),
        F.when(F.col("_date").isNull(), F.lit("invalid_date")),
        F.when(F.col("_amount").isNull() | (F.col("_amount") < 0), F.lit("invalid_amount")),
        F.when(~_blank("order_id") & (F.col("_rn") > 1), F.lit("duplicate_order_id")),
    )
    reasons = F.filter(checks, lambda x: x.isNotNull())
    flagged = parsed.withColumn("_reasons", reasons)
    clean = flagged.filter(F.size("_reasons") == 0).select(*base)
    quarantine = (flagged.filter(F.size("_reasons") > 0)
                  .withColumn("reject_reason", F.concat_ws(";", "_reasons"))
                  .select(*base, "reject_reason"))
    return clean, quarantine


def reason_counts(quarantine: DataFrame) -> dict:
    rows = (quarantine.select(F.explode(F.split("reject_reason", ";")).alias("r"))
            .groupBy("r").count().collect())
    return {r["r"]: r["count"] for r in rows}
