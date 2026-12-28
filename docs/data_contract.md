cat << 'EOF' > docs/data_contract.md
# Data Contract — NYC TLC Yellow Taxi Mobility

## 5V Summary
- **Volume:** 3,475,226 rows in `yellow_tripdata_2025-01.parquet` (20 columns); deterministic local sample of 20,000 rows in `data/sample_yellow_taxi.parquet`.
- **Velocity:** Monthly batch Parquet + Taxi Zone Lookup CSV; near-real-time trip event stream via Kafka (`nyc.tlc.yellow.trips`).
- **Variety:** Columnar Parquet trips (`data/sample_yellow_taxi.parquet`) + relational CSV lookup (`data/sample_taxi_zone_lookup.csv`).
- **Veracity:** Blocking checks reject `PULocationID`/`DOLocationID` outside valid lookup IDs, `tpep_dropoff_datetime < tpep_pickup_datetime`, or `total_amount <= 0`.
- **Value:** Hourly zone demand forecasting, borough revenue share, airport/CBD surcharge tracking.

## Core KPIs
- Total trips & passenger volume
- Mean/median `fare_amount` and `total_amount`
- Revenue per hour (`sum(total_amount)` / active hours)
- Airport & CBD surcharge share (`Airport_fee`, `congestion_surcharge`, `cbd_congestion_fee`)

## Key Columns & Surcharges
| Column | Type | Notes |
| --- | --- | --- |
| `tpep_pickup_datetime` | timestamp | Partition/event key |
| `tpep_dropoff_datetime` | timestamp | Must be `>= tpep_pickup_datetime` |
| `PULocationID` / `DOLocationID` | int | Join keys to `taxi_zone_lookup.LocationID` |
| `fare_amount` / `total_amount` | double | Base and total fare; must be `> 0` for clean/gold |
| `congestion_surcharge` | double | Manhattan congestion surcharge |
| `Airport_fee` | double | Airport pickup fee |
| `cbd_congestion_fee` | double | Central Business District congestion fee (2025+ schema) |
EOF