# Cloud Cost Estimate & Soutenance Demo Runbook

## Indicative Monthly Cloud Sizing (Batch + Serving, USD)
Assumes moderate daily NYC TLC batches (~1M–3M rows/day) with auto-pause/spot workers; verify current regional tariffs before budgeting:

| Layer | Reference Sizing | Est. Monthly Cost |
| :--- | :--- | :--- |
| Object Storage (S3 / GCS / MinIO) | ~50–200 GB raw/clean/gold Parquet + lifecycle | ~$2–$6 |
| Spark Compute (EMR Serverless / Dataproc) | Ephemeral batch jobs (4 vCPU, 16 GB driver/executors) | ~$25–$75 |
| Orchestration (Managed Airflow) | Small scheduler + worker, 1 DAG/day | ~$30–$60 |
| Dashboard Hosting | Single container / Streamlit app | ~$7–$20 |
| **Total (indicative)** | | **~$64–$161 / mo** |

## 3-Minute Demo Sequence
1. **Containers & MinIO:** Show `docker ps` (`tlc-spark-master`, `tlc-minio`, `tlc-kafka`) and `mcli ls -r local/gold`.
2. **Quality & Lakehouse:** Point out `reports/quality_report.json` and `pickup_hour=` partitioning in `clean/`.
3. **MLlib Forecast:** Show `ml/metrics.json` comparing lag-1 baseline vs. Spark MLlib regressors.
4. **Dashboard:** Launch `streamlit run dashboard/app.py` and filter by borough.
