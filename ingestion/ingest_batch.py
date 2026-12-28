import os
from pathlib import Path
import boto3


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
    )


def upload_idempotent(s3, bucket: str, key: str, local_path: Path) -> None:
    if not local_path.exists():
        raise FileNotFoundError(f"Missing input file: {local_path}")
    s3.upload_file(str(local_path), bucket, key)
    print(f"Uploaded s3://{bucket}/{key} ({local_path.stat().st_size} bytes)")


def main() -> None:
    s3 = get_s3_client()
    bucket = os.getenv("MINIO_RAW_BUCKET", "raw")

    upload_idempotent(
        s3,
        bucket,
        "yellow_taxi/year=2025/month=01/sample_yellow_taxi.parquet",
        Path("data/sample_yellow_taxi.parquet"),
    )
    upload_idempotent(
        s3,
        bucket,
        "taxi_zone_lookup/sample_taxi_zone_lookup.csv",
        Path("data/sample_taxi_zone_lookup.csv"),
    )


if __name__ == "__main__":
    main()
