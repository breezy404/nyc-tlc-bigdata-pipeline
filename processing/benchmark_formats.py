from pathlib import Path
import time
from pyspark.sql import SparkSession


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("nyc-tlc-format-benchmark")
        .master("local[*]")
        .getOrCreate()
    )

    parquet_path = "data/sample_yellow_taxi.parquet"
    csv_tmp = Path("/tmp/bench_yellow_taxi_csv")

    t0 = time.perf_counter()
    df_parquet = spark.read.parquet(parquet_path)
    pq_count = df_parquet.count()
    t_parquet = time.perf_counter() - t0

    df_parquet.coalesce(1).write.mode("overwrite").option("header", True).csv(str(csv_tmp))
    csv_file = next(csv_tmp.glob("part-*.csv"))

    t0 = time.perf_counter()
    df_csv = spark.read.option("header", True).option("inferSchema", True).csv(str(csv_tmp))
    csv_count = df_csv.count()
    t_csv = time.perf_counter() - t0

    pruned = (
        df_parquet
        .select("PULocationID", "DOLocationID", "total_amount", "cbd_congestion_fee")
        .filter("PULocationID = 132")
    )

    plan_text = pruned._jdf.queryExecution().toString()
    Path("docs").mkdir(parents=True, exist_ok=True)
    Path("docs/explain_plans.txt").write_text(plan_text, encoding="utf-8")

    print(f"Parquet rows={pq_count}, read={t_parquet:.3f}s, size={Path(parquet_path).stat().st_size} B")
    print(f"CSV     rows={csv_count}, read={t_csv:.3f}s, size={csv_file.stat().st_size} B")
    print("Saved execution plan to docs/explain_plans.txt")
    pruned.explain(True)

    spark.stop()


if __name__ == "__main__":
    main()
