"""Streaming feature assembly and model inference placeholder."""

# TODO: Read standardized Silver events and feature data from MinIO, not Kafka.
# TODO: Maintain customer history and assemble customer and terminal features;
#       persist inference features under storage.gold_features_path in MinIO.
# TODO: Score only event_type="transaction"; feedback updates eligible label state
#       and evaluation joins, never creates another transaction or prediction.
# TODO: Check model feature version and order before streaming inference.
# TODO: Apply the packaged threshold and persist predictions under
#       storage.gold_predictions_path; optionally write directly to PostgreSQL
#       for Streamlit. Intermediate features/predictions do not use Kafka topics.
