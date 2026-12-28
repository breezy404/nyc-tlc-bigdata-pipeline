
# 🚕 NYC TLC Urban Mobility — Big Data Lakehouse & Demand Forecasting

![Python](https://img.shields.io/badge/Python-3.10+-3776AB?logo=python&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C?logo=apachespark&logoColor=white)
![MinIO](https://img.shields.io/badge/MinIO-S3%20Lakehouse-C72C48?logo=minio&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Streaming-231F20?logo=apachekafka&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Airflow-Orchestration-017CEE?logo=apacheairflow&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-Dashboard-FF4B4B?logo=streamlit&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

End-to-end, containerized **Medallion Lakehouse (Bronze / Silver / Gold)** pipeline built on NYC TLC Yellow Taxi data—featuring blocking data quality gates, Spark SQL & MLlib demand forecasting, Airflow orchestration, and an interactive Streamlit dashboard.

---

## 🏗️ Architecture

```text
  [Raw Data: Yellow Taxi Parquet + Taxi Zone CSV]
                        │
          ┌─────────────┴─────────────┐
          ▼                           ▼
   Kafka (Streaming)         Spark 3.5 ETL (Batch)
                                      │
                        Blocking Quality Gates (quality_gates.py)
                                      │
                      ┌───────────────┴───────────────┐
                      ▼                               ▼
            Silver (Clean Parquet)          Gold (Hourly Borough KPIs)
          partitioned by pickup_hour      broadcast join + Spark SQL windows
                      │                               │
                      └───────────────┬───────────────┘
                                      ▼
                          MinIO Object Storage (S3)
                      (raw / clean / gold / ML models)
                                      │
                      ┌───────────────┴───────────────┐
                      ▼                               ▼
         Spark MLlib Demand Forecast         Streamlit Dashboard
      (RF / GBT vs. naive lag-1 baseline)     (KPIs, Charts, Audit)

      📂 Project Structure  
      nyc-tlc-bigdata-pipeline/
├── airflow/dags/       # Airflow DAG (nyc_tlc_bigdata_pipeline)
├── dashboard/          # Streamlit app (app.py)
├── data/               # Sample Yellow Taxi Parquet & Zone Lookup CSV
├── docs/               # Cloud cost estimate, demo runbook & project report
├── ingestion/          # Batch ingestion & Kafka producer/consumer
├── ml/                 # MLlib training (train_demand.py) & metrics.json
├── processing/         # Lakehouse ETL (transform_lakehouse.py) & quality_gates.py
├── reports/            # Before/after data quality report (quality_report.json)
└── docker-compose.yml  # Spark 3.5, MinIO, Kafka stack
