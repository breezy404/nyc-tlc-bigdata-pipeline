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
    report_path = Path("/opt/project/docs/quality_report.md")

    trips = spark.read.parquet(trips_path)
    zones = spark.read.option("header", True).option("inferSchema", True).csv(zones_path)
    valid_ids = {r["LocationID"] for r in zones.select("LocationID").distinct().collect()}

    before_count = trips.count()

    invalid_cond = (
        F.col("tpep_pickup_datetime").isNull()
        | F.col("tpep_dropoff_datetime").isNull()
        | (F.col("tpep_dropoff_datetime") < F.col("tpep_pickup_datetime"))
        | (F.col("total_amount").isNull())
        | (F.col("total_amount") <= 0)
        | (~F.col("PULocationID").isin(list(valid_ids)))
        | (~F.col("DOLocationID").isin(list(valid_ids)))
    )

    bad_count = trips.filter(invalid_cond).count()
    clean_df = trips.filter(~invalid_cond)
    after_count = clean_df.count()
    bad_ratio = (bad_count / before_count) if before_count else 1.0

    report_lines = [
        "# Data Quality Report (Before / After)",
        "",
        f"- **Before rows:** {before_count}",
        f"- **Rejected / quarantined rows:** {bad_count} ({bad_ratio:.2%})",
        f"- **After rows (passed gates):** {after_count}",
        "- **Rules enforced:** non-null timestamps, `dropoff >= pickup`, `total_amount > 0`, valid `PULocationID` & `DOLocationID` in `taxi_zone_lookup.csv`.",
    ]
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text("\n".join(report_lines) + "\n", encoding="utf-8")
    print("\n".join(report_lines))

    # Blocking gate: fail if > 25% of rows fail or clean set is empty
    if after_count == 0 or bad_ratio > 0.25:
        spark.stop()
        raise RuntimeError(f"Quality gate BLOCKED pipeline: bad_ratio={bad_ratio:.2%}, after={after_count}")

    spark.stop()


if __name__ == "__main__":
    main()