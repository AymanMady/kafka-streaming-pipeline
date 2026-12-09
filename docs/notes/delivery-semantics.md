# Delivery semantics

| Semantics | Meaning | Risk |
|---|---|---|
| At-most-once | commit offset before processing | data loss |
| At-least-once | process, then commit offset | duplicates |
| Exactly-once | effects applied once | needs coordination |

## Practical exactly-once

End-to-end exactly-once is usually built as **at-least-once delivery +
idempotent writes**: upsert on an event id, or store the consumed offsets in
the same transaction as the results.

## Kafka

Idempotent producers (`enable.idempotence=true`) prevent duplicates from
producer retries. Spark Structured Streaming uses checkpoints plus idempotent
or transactional sinks.
