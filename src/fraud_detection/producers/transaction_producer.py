"""Label-free transaction replay to fraud.events placeholder."""

# TODO: Read the dataset in event-time order and apply the configured replay speed.
# TODO: Publish to KAFKA_EVENTS_TOPIC=fraud.events, keyed by terminal_id.
# TODO: Allowlist event_id, event_type="transaction", run_id, transaction_id,
#       customer_id, terminal_id, transaction_time, emitted_at, and amount only.
#       Exclude actual_label, TX_FRAUD, TX_FRAUD_SCENARIO, and precomputed features.
# TODO: Preserve dataset transaction_time; set emitted_at to actual wall-clock
#       publishing time (not simulated time); use the README event contract.
# TODO: Synchronize simulated time with the feedback producer.
