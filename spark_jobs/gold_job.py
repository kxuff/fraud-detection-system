"""spark-submit entry point for Silver to Gold B11 features."""

from fraud_detection.streaming.gold_job import main


if __name__ == "__main__":
    raise SystemExit(main())
