"""spark-submit entry point for the repository's Kafka-to-Bronze job."""

from fraud_detection.streaming.ingestion_job import main


if __name__ == "__main__":
    raise SystemExit(main())
