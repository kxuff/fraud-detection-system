#!/bin/bash
# Idempotent topic initialization; fail the task if any command fails.
set -euo pipefail

# Only the shared business topic is managed here. Leave existing and internal
# topics untouched; --if-not-exists does not change an existing topic's settings.
kafka-topics --bootstrap-server broker:29092 --create --if-not-exists \
    --topic fraud.events --partitions 1 --replication-factor 1
kafka-topics --bootstrap-server broker:29092 --describe --topic fraud.events
echo "Kafka business topic initialized."
