# PowerShell script to create Kafka topic for document operations
# This is a convenience script for local development on Windows

docker exec kafka kafka-topics --create `
  --topic document-operations `
  --bootstrap-server localhost:9092 `
  --partitions 3 `
  --replication-factor 1 `
  --if-not-exists

Write-Host "Kafka topic 'document-operations' created (or already exists)"
