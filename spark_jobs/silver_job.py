"""spark-submit entry point for the repository's Bronze-to-Silver job."""

from fraud_detection.streaming.silver_job import main


if __name__ == "__main__":
    raise SystemExit(main())
