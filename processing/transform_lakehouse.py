from pyspark.sql import SparkSession, functions as F, Window


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("nyc-tlc-transform-lakehouse")
        .master("local[*]")
        .getOrCreate()
    )

    trips = spark.read.parquet("/opt/project/data/sample_yellow_taxi.parquet")
    zones = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv("/opt/project/data/sample_taxi_zone_lookup.csv")
    )

    clean = (
        trips
        .filter(
            F.col("tpep_pickup_datetime").isNotNull()
            & F.col("tpep_dropoff_datetime").isNotNull()
            & (F.col("tpep_dropoff_datetime") >= F.col("tpep_pickup_datetime"))
            & (F.col("total_amount") > 0)
        )
        .withColumn("pickup_hour", F.date_trunc("hour", F.col("tpep_pickup_datetime")))
        .withColumn("cbd_fee", F.coalesce(F.col("cbd_congestion_fee"), F.lit(0.0)))
    )

    pu_zones = F.broadcast(
        zones.select(
            F.col("LocationID").alias("pu_id"),
            F.col("Borough").alias("pickup_borough"),
            F.col("Zone").alias("pickup_zone"),
        )
    )
    do_zones = F.broadcast(
        zones.select(
            F.col("LocationID").alias("do_id"),
            F.col("Borough").alias("dropoff_borough"),
            F.col("Zone").alias("dropoff_zone"),
        )
    )

    enriched = (
        clean
        .join(pu_zones, clean["PULocationID"] == pu_zones["pu_id"], "inner")
        .join(do_zones, clean["DOLocationID"] == do_zones["do_id"], "left")
        .drop("pu_id", "do_id")
    )

    enriched.write.mode("overwrite").partitionBy("pickup_hour").parquet("/tmp/lakehouse/clean/yellow_taxi")

    enriched.createOrReplaceTempView("trips_clean")
    hourly_borough = spark.sql("""
        SELECT
            pickup_hour,
            pickup_borough,
            COUNT(*) AS trip_count,
            ROUND(SUM(total_amount), 2) AS revenue_total,
            ROUND(SUM(cbd_fee), 2) AS cbd_fee_total
        FROM trips_clean
        GROUP BY pickup_hour, pickup_borough
    """)

    w_rolling = Window.partitionBy("pickup_borough").orderBy("pickup_hour").rowsBetween(-2, 0)
    w_hour = Window.partitionBy("pickup_hour")

    gold = (
        hourly_borough
        .withColumn("rolling_3h_trips", F.sum("trip_count").over(w_rolling))
        .withColumn("hour_total_revenue", F.sum("revenue_total").over(w_hour))
        .withColumn(
            "borough_revenue_share",
            F.round(F.col("revenue_total") / F.col("hour_total_revenue"), 4),
        )
    )

    gold.write.mode("overwrite").parquet("/tmp/lakehouse/gold/hourly_borough_kpis")
    gold.orderBy(F.desc("revenue_total")).show(10, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
