"""Availability-gated feedback replay to fraud.events placeholder."""

# TODO: Run alongside transaction replay using the same simulated clock and speed.
# TODO: Set available_at = original transaction_time + feedback.label_delay_days
#       (default 7 simulated days); publish only when the shared clock >= available_at.
# TODO: Publish to KAFKA_EVENTS_TOPIC=fraud.events, keyed by terminal_id.
# TODO: Emit event_id, event_type="feedback", run_id, transaction_id, customer_id,
#       terminal_id, original transaction_time, emitted_at, actual_label, available_at.
#       Map the dataset's true label to actual_label; do not replace transaction_time
#       with available_at. Set emitted_at to actual wall-clock publishing time.
# TODO: Follow the README event contract; feedback updates labels, not predictions.
# TODO: Include historical transactions whose labels become available during replay.
