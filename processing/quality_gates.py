import json
from pathlib import Path
from pyspark.sql import SparkSession, functions as F


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("nyc-tlc-quality-gates")
        .master("local[*]")
        .getOrCreate()
    )

    trips_path = "/opt/project/data/sample_yellow_taxi.parquet"
    zones_path = "/opt/project/data/sample_taxi_zone_lookup.csv"

    raw_trips = spark.read.parquet(trips_path)
    zones = spark.read.option("header", True).option("inferSchema", True).csv(zones_path)

    required_cols = {
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "PULocationID",
        "DOLocationID",
        "total_amount",
        "cbd_congestion_fee",
    }
    missing = sorted(required_cols - set(raw_trips.columns))
    if missing:
        raise AssertionError(f"Missing required TLC columns: {missing}")

    before_count = raw_trips.count()
    if before_count == 0:
        raise AssertionError("Raw yellow taxi dataset is empty")

    zone_count = zones.count()
    if zone_count == 0:
        raise AssertionError("Taxi zone lookup table is empty")

    valid_cond = (
        F.col("tpep_pickup_datetime").isNotNull()
        & F.col("tpep_dropoff_datetime").isNotNull()
        & (F.col("tpep_dropoff_datetime") >= F.col("tpep_pickup_datetime"))
        & F.col("PULocationID").isNotNull()
        & F.col("total_amount").isNotNull()
        & (F.col("total_amount") > 0.0)
    )

    clean_trips = raw_trips.filter(valid_cond)
    after_count = clean_trips.count()
    rejected_count = before_count - after_count

    null_pu_before = raw_trips.filter(F.col("PULocationID").isNull()).count()
    bad_fare_before = raw_trips.filter(
        F.col("total_amount").isNull() | (F.col("total_amount") <= 0.0)
    ).count()
    bad_ts_before = raw_trips.filter(
        F.col("tpep_pickup_datetime").isNull()
        | F.col("tpep_dropoff_datetime").isNotNull()
        & (F.col("tpep_dropoff_datetime") < F.col("tpep_pickup_datetime"))
    ).count()

    # Blocking gate: reject if > 50% of rows fail or if zero rows survive
    rejection_rate = rejected_count / before_count
    if after_count == 0 or rejection_rate > 0.5:
        raise AssertionError(
            f"Quality gate failed: rejected {rejected_count}/{before_count} ({rejection_rate:.1%})"
        )

    report = {
        "status": "PASSED",
        "zones_rows": zone_count,
        "before": {
            "rows": before_count,
            "null_PULocationID": null_pu_before,
            "invalid_total_amount": bad_fare_before,
            "invalid_timestamps": bad_ts_before,
        },
        "after": {
            "rows": after_count,
            "rejected_rows": rejected_count,
            "rejection_rate": round(rejection_rate, 4),
        },
    }

    out_path = Path("/tmp/lakehouse/quality_report.json")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))

    spark.stop()


if __name__ == "__main__":
    main()
