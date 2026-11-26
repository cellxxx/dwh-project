import os
import json
import logging

from collections import defaultdict
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Consumer, TopicPartition

from src.archiver.storage import S3Storage


TOPICS = {
    "cinema.events": "events",
    "cinema.profile_changes": "profile_changes",
}


def create_consumer() -> Consumer:
    config = {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "group.id": "s3-archiver",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    }
    consumer = Consumer(config)
    consumer.subscribe(list(TOPICS.keys()))
    return consumer


def deserialize_message(message) -> dict:
    if message.error():
        raise ValueError(f"Kafka error: {message.error()}")

    record = json.loads(message.value().decode("utf-8"))
    record["kafka_topic"] = message.topic()
    record["kafka_partition"] = message.partition()
    record["kafka_offset"] = message.offset()
    record["ingested_at"] = datetime.now(timezone.utc).isoformat()
    return record


def archive_batch(
    messages: list,
    storage: S3Storage,
) -> list[TopicPartition]:
    groups = defaultdict(list)

    for message in messages:
        record = deserialize_message(message)
        groups[
            (message.topic(), message.partition())
        ].append(record)
    
    offsets = []
    for (topic, partition), records in groups.items():
        max_offset = max(r["kafka_offset"] for r in records)
        min_offset = min(r["kafka_offset"] for r in records)
        file_id = uuid4().hex
        key = f"raw/{TOPICS[topic]}/p{partition}/{min_offset}-{max_offset}_{file_id}.jsonl"

        storage.write_jsonl(key, records)

        offsets.append(TopicPartition(topic, partition, max_offset + 1))

    return offsets


def main():
    consumer = create_consumer()

    try:
        storage = S3Storage()
        
        while True:
            messages = consumer.consume(num_messages=500, timeout=5.0)
            if not messages:
                continue

            offsets = archive_batch(messages, storage)
            if not offsets:
                continue

            committed = consumer.commit(offsets=offsets, asynchronous=False)

            for tp in committed:
                if tp.error:
                    logging.error(
                        "Commit failed for %s p%d: %s",
                        tp.topic, tp.partition, tp.error,
                    )
                    raise RuntimeError(
                        f"Commit failed for {tp.topic} p{tp.partition}: {tp.error}"
                    )

            logging.info(
                "Archived %d messages, committed %d partitions",
                len(messages), len(offsets),
            )

    except KeyboardInterrupt:
        logging.info("Archiver stopped")

    finally:
        consumer.close()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    main()
