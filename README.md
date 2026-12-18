# Cloud ETL & Data Quality Pipeline

A PySpark pipeline that validates incoming order data and never silently drops a row: every record is either **clean** or **quarantined with the reason it failed**. Quarantined rows can be corrected and **reprocessed safely** without creating duplicates.

## What it does
```
orders.csv --> schema check --> row-level rules --> clean/ (Parquet)
                                      |
                                      +--> quarantine/ (CSV + reject_reason) --> fix --> reprocess
                                      +--> metrics.json (counts per reject reason)
```

**Rules:** required columns present, `order_id` and `customer_id` not blank, `order_date` parses as `yyyy-MM-dd`, `amount` is numeric and not negative, and no duplicate `order_id` (first occurrence is kept).

**Reprocessing:** corrected rows are re-validated. Rows whose `order_id` already exists in `clean/` are skipped, so running it twice never double-inserts.

## Run it
```bash
pip install -r requirements.txt        # needs Java 17+ for Spark
python -m src.pipeline run --input data/sample_orders.csv --out out
python -m pytest -q                    # 4 tests, ~1 min (Spark start-up)
```
Sample result on `data/sample_orders.csv` (20 rows with deliberate defects): 13 clean, 7 quarantined.

## Design notes
- **Quarantine instead of fail-fast:** one bad row should not block 1M good ones, but it must stay visible and recoverable.
- **ANSI mode off:** malformed values become NULL and are flagged by an explicit rule instead of crashing the job.
- **Idempotent reprocess:** a left-anti join against existing `clean/` keys prevents duplicates on re-runs.
- **Cloud-ready:** Spark reads and writes `s3://` paths when the Hadoop S3 connector is configured (as on AWS Glue/EMR). `infra/state_machine.json` is a reference Step Functions definition for orchestrating a Glue job.

## Limitations (honest)
- Tested locally with PySpark only. The Step Functions file is a reference and has **not** been deployed.
- Sample data is tiny and synthetic. No performance claims are made.
- Possible next steps: partitioned output by date, schema evolution handling, data-quality metrics pushed to CloudWatch.
