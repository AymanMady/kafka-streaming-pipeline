# Batch vs streaming

| | Batch | Micro-batch | Streaming |
|---|---|---|---|
| Typical latency | hours | seconds to minutes | sub-second |
| Example tools | Airflow + SQL, Spark | Spark Structured Streaming | Kafka Streams, Flink |
| Reprocessing | rerun the date range | replay offsets | replay offsets, state rebuild |
| Operational cost | low | medium | high |

## Questions to ask

1. Who consumes the data, and how fresh must it be? A daily report does not
   need streaming.
2. Does the logic need state across events (sessions, joins over time)?
   Stateful streaming is the hardest part to operate.
3. Can the source be replayed? Without replay, streaming bugs lose data.

Start with batch, move the parts that truly need low latency to streaming, and
keep a batch path to rebuild them.
