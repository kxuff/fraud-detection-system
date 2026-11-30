#!/bin/sh
# Idempotent bucket initialization; never enable anonymous access.
set -eu

mc alias set fraud http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"
for bucket in bronze silver gold artifacts; do
    mc mb --ignore-existing "fraud/$bucket"
    mc anonymous set none "fraud/$bucket"
done
mc ls fraud
echo "Private MinIO buckets initialized."
