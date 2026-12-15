"""spark-submit entry point for trusted FDH historical ingestion."""

from fraud_detection.batch.ingest_history import main


if __name__ == "__main__":
    raise SystemExit(main())
