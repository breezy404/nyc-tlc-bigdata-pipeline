
import json
import os
import pandas as pd
from kafka import KafkaProducer


def main() -> None:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_TOPIC", "nyc.tlc.yellow.trips")
    limit = int(os.getenv("KAFKA_SAMPLE_LIMIT", "500"))

    df = pd.read_parquet("data/sample_yellow_taxi.parquet").head(limit)
    df["tpep_pickup_datetime"] = df["tpep_pickup_datetime"].astype(str)
    df["tpep_dropoff_datetime"] = df["tpep_dropoff_datetime"].astype(str)

    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    for _, row in df.iterrows():
        payload = row.to_dict()
        producer.send(topic, key=payload["tpep_pickup_datetime"], value=payload)

    producer.flush()
    producer.close()
    print(f"Published {len(df)} events to {topic} on {bootstrap}")


if __name__ == "__main__":
    main()


