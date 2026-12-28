# Data Quality Report (Before / After)

- **Before rows:** 20000
- **Rejected / quarantined rows:** 571 (2.85%)
- **After rows (passed gates):** 19429
- **Rules enforced:** non-null timestamps, `dropoff >= pickup`, `total_amount > 0`, valid `PULocationID` & `DOLocationID` in `taxi_zone_lookup.csv`.
