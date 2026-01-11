#!/bin/bash

# Script to create Kafka topic for document operations
# This is a convenience script for local development

docker exec kafka kafka-topics --create \
  --topic document-operations \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1 \
  --if-not-exists

echo "Kafka topic 'document-operations' created (or already exists)"
