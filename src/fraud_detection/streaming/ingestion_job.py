"""Spark Kafka-to-MinIO Bronze ingestion placeholder."""

# TODO: Subscribe only to KAFKA_EVENTS_TOPIC=fraud.events for both event types.
# TODO: Persist raw events and Kafka metadata to storage.bronze_path in MinIO;
#       keep ingestion separate from downstream Silver standardization and inference.
# TODO: Downstream processing reads Bronze from MinIO, validates the README event
#       contract, and writes standardized transactions/feedback to storage.silver_path.
# TODO: Log errors and retain invalid records in storage.quarantine_path when
#       implemented; downstream reads only Bronze events, not the quarantine prefix.
# TODO: Define event-time handling, replay recovery, and checkpoint behavior.
