# Future checks

Add tests alongside implementations. Cover label-free transaction events, the shared replay clock and seven-day feedback delay, cutoff-eligible labels, historical state, and batch/streaming feature consistency. Check ordered model features, feature versions, stored-result replay behavior, and evaluation with missing feedback.

For the future producer/consumer implementations, verify the README event
contract: both event types use `fraud.events` and `terminal_id` keys; transactions
contain only common fields plus `amount`, with no labels or dataset features.
Check that feedback retains original transaction timestamps, publishes only at
or after simulated `available_at`, and uses actual publishing time for
`emitted_at`. Feedback must never count as a new transaction or trigger inference.
Verify MinIO Bronze/Silver processing, separate Gold features/predictions paths,
and logs plus quarantine handling when those modules are implemented.

Validate Compose without starting containers using `docker compose config --quiet`.
For an already running broker, the read-only metadata smoke check is:

```powershell
docker compose exec broker kafka-topics --bootstrap-server broker:29092 --describe --topic fraud.events
```

Do not create a separate smoke topic, publish test messages into the business
topic, alter Kafka internal topics, or reset offsets for this check.

No tests, training, data downloads, or service startup are required for this skeleton.
