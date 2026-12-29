
import json
import time
from io import BytesIO
from uuid import uuid4
from datetime import datetime, timezone

import boto3
import pandas as pd

from kafka import KafkaConsumer
from kafka.structs import TopicPartition, OffsetAndMetadata


# 1. CONFIGURATION

KAFKA_BOOTSTRAP = "localhost:29092"

KAFKA_TOPICS = [
    "banking_server.public.customers",
    "banking_server.public.accounts",
    "banking_server.public.transactions"
]

CONSUMER_GROUP = "banking-s3-sink-v1"

BATCH_SIZE = 50
MAX_WAIT_SECONDS = 30

S3_BUCKET = "banking-data-lake-607987766915"
AWS_REGION = "ap-south-1"


# 2. AWS S3 CONNECTION

session = boto3.Session(region_name=AWS_REGION)
s3 = session.client("s3")


# 3. KAFKA CONSUMER

consumer = KafkaConsumer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    group_id=CONSUMER_GROUP,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

consumer.subscribe(KAFKA_TOPICS)


# 4. BATCH CONFIGURATION

batch = []
last_flush_time = time.monotonic()

print("Kafka to S3 consumer started.")


# 5. WRITE BATCH TO S3

def flush_batch():

    global last_flush_time

    if not batch:
        return

    print(f"Preparing batch of {len(batch)} events...")

    grouped_records = {}

    for record in batch:
        topic = record["topic"]
        grouped_records.setdefault(topic, []).append(record)

    for topic, records in grouped_records.items():

        df = pd.DataFrame(records)

        parquet_buffer = BytesIO()

        df.to_parquet(
            parquet_buffer,
            engine="pyarrow",
            index=False
        )

        parquet_buffer.seek(0)

        now = datetime.now(timezone.utc)

        object_key = (
            f"bronze/"
            f"topic={topic}/"
            f"ingest_date={now:%Y-%m-%d}/"
            f"hour={now:%H}/"
            f"batch_{uuid4().hex}.parquet"
        )

        s3.upload_fileobj(
            parquet_buffer,
            S3_BUCKET,
            object_key
        )

        print(
            f"Uploaded {len(records)} events: "
            f"s3://{S3_BUCKET}/{object_key}"
        )

    # Commit Kafka offsets only after successful S3 uploads

    offsets_to_commit = {}

    for record in batch:

        topic_partition = TopicPartition(
            record["topic"],
            record["partition"]
        )

        next_offset = record["offset"] + 1

        previous = offsets_to_commit.get(topic_partition)

        if previous is None or next_offset > previous:
            offsets_to_commit[topic_partition] = next_offset

    commit_metadata = {
        topic_partition: OffsetAndMetadata(offset, "")
        for topic_partition, offset in offsets_to_commit.items()
    }

    consumer.commit(offsets=commit_metadata)

    print("Kafka offsets committed successfully.")

    batch.clear()

    last_flush_time = time.monotonic()


# 6. MAIN KAFKA CONSUMPTION LOOP

try:

    while True:

        messages = consumer.poll(
            max_records=500,
            timeout_ms=1000
        )

        for topic_partition, records in messages.items():

            for message in records:

                batch.append({
                    "topic": message.topic,
                    "partition": message.partition,
                    "offset": message.offset,
                    "kafka_timestamp_ms": message.timestamp,

                    "key": (
                        message.key.decode("utf-8", errors="replace")
                        if message.key is not None
                        else None
                    ),

                    "value_json": json.dumps(message.value)
                })

        if len(batch) >= BATCH_SIZE:

            flush_batch()

        elif (
            batch
            and time.monotonic() - last_flush_time >= MAX_WAIT_SECONDS
        ):

            flush_batch()


except KeyboardInterrupt:

    print("Shutdown requested. Flushing remaining events...")
    flush_batch()


finally:

    consumer.close()
    print("Kafka consumer closed.")
