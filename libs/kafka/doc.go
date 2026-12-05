// Package kafka provides provider-neutral producers and consumers with shared
// configuration, errors, tracing, metrics, and health checks. Import
// libs/kafka-rdkafka or libs/kafka-franz for its side effect to select a driver.
//
// [Producer.Send] performs bounded, idempotent, synchronous sends. [Consumer.Run]
// dispatches records with context metadata, retries failures, uses a dead-letter
// topic when configured, and commits only completed work.
//
// Delivery is at least once; handlers must deduplicate. Package kafkatest is the
// provider conformance suite. README.md compares providers and configuration.
package kafka
