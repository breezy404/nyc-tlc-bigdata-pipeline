
import json
from pathlib import Path
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor, RandomForestRegressor
from pyspark.sql import SparkSession, Window, functions as F


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("nyc-tlc-demand-forecast")
        .master("local[*]")
        .getOrCreate()
    )

    gold_path = "/tmp/lakehouse/gold/hourly_borough_kpis"
    df = spark.read.parquet(gold_path)

    w_borough = Window.partitionBy("pickup_borough").orderBy("pickup_hour")
    features_df = (
        df
        .withColumn("hour_of_day", F.hour("pickup_hour").cast("double"))
        .withColumn("day_of_week", F.dayofweek("pickup_hour").cast("double"))
        .withColumn("lag_1h_trips", F.lag("trip_count", 1).over(w_borough))
        .withColumn("lag_2h_trips", F.lag("trip_count", 2).over(w_borough))
        .withColumn("lag_3h_trips", F.lag("trip_count", 3).over(w_borough))
        .withColumn("rolling_3h_trips_d", F.col("rolling_3h_trips").cast("double"))
        .withColumn("label", F.col("trip_count").cast("double"))
        .filter(F.col("lag_1h_trips").isNotNull())
        .fillna(0.0, subset=["lag_2h_trips", "lag_3h_trips", "rolling_3h_trips_d"])
    )

    # Chronological split (last 20% of hours as test set to prevent leakage)
    hours = [r["pickup_hour"] for r in features_df.select("pickup_hour").distinct().orderBy("pickup_hour").collect()]
    split_idx = max(1, int(len(hours) * 0.8))
    cutoff = hours[split_idx - 1] if len(hours) > 1 else hours[0]

    train_df = features_df.filter(F.col("pickup_hour") <= cutoff)
    test_df = features_df.filter(F.col("pickup_hour") > cutoff)
    if test_df.count() == 0:
        train_df, test_df = features_df.randomSplit([0.8, 0.2], seed=42)

    rmse_eval = RegressionEvaluator(labelCol="label", predictionCol="prediction", metricName="rmse")
    mae_eval = RegressionEvaluator(labelCol="label", predictionCol="prediction", metricName="mae")

    # Naive lag-1 baseline
    baseline_preds = test_df.withColumn("prediction", F.col("lag_1h_trips").cast("double"))
    baseline_rmse = rmse_eval.evaluate(baseline_preds)
    baseline_mae = mae_eval.evaluate(baseline_preds)

    indexer = StringIndexer(inputCol="pickup_borough", outputCol="borough_idx", handleInvalid="keep")
    encoder = OneHotEncoder(inputCols=["borough_idx"], outputCols=["borough_ohe"])
    assembler = VectorAssembler(
        inputCols=[
            "borough_ohe",
            "hour_of_day",
            "day_of_week",
            "lag_1h_trips",
            "lag_2h_trips",
            "lag_3h_trips",
            "rolling_3h_trips_d",
        ],
        outputCol="features",
    )

    candidates = {
        "random_forest": RandomForestRegressor(featuresCol="features", labelCol="label", numTrees=40, maxDepth=6, seed=42),
        "gbt": GBTRegressor(featuresCol="features", labelCol="label", maxIter=40, maxDepth=4, seed=42),
    }

    results = {
        "baseline_lag1": {
            "rmse": round(baseline_rmse, 4),
            "mae": round(baseline_mae, 4),
        }
    }

    best_name = None
    best_rmse = float("inf")
    best_model = None

    for name, reg in candidates.items():
        model = Pipeline(stages=[indexer, encoder, assembler, reg]).fit(train_df)
        preds = model.transform(test_df)
        rmse = rmse_eval.evaluate(preds)
        mae = mae_eval.evaluate(preds)
        results[name] = {
            "rmse": round(rmse, 4),
            "mae": round(mae, 4),
        }
        if rmse < best_rmse:
            best_rmse = rmse
            best_name = name
            best_model = model

    results["best_model"] = best_name
    results["train_rows"] = train_df.count()
    results["test_rows"] = test_df.count()

    if best_model is not None:
        best_model.write().overwrite().save("/tmp/lakehouse/models/demand_forecast")

    out_path = Path("/tmp/lakehouse/metrics.json")
    out_path.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(results, indent=2))

    spark.stop()


if __name__ == "__main__":
    main()
