# Engineering notes

Short reference notes on the data-engineering practices applied (or worth
applying) in this project. Each note is self-contained.

- [Window functions cheat sheet](window-functions.md) — common analytical patterns
- [Secrets management](secrets-management.md) — keeping credentials out of the repository
- [Late-arriving data](late-arriving-data.md) — event time, watermarks and corrections
- [Change data capture](change-data-capture.md) — streaming database changes instead of polling
- [PostgreSQL indexing](postgres-indexing.md) — when indexes help analytical workloads
- [Kafka partition keys](kafka-partition-keys.md) — choosing the message key decides ordering and load balance
- [Backfills](backfills.md) — how to reprocess a historical date range safely
- [Testing data pipelines](testing-data-pipelines.md) — unit, integration and data tests
- [Data contracts](data-contracts.md) — agreeing on schema and semantics with producers
- [Data retention](data-retention.md) — how long each layer keeps data
- [Retries and backoff](retries-and-backoff.md) — recovering from transient failures
- [dbt tests](dbt-tests.md) — generic, singular and unit tests and where to put them
- [Idempotent loads](idempotent-loads.md) — running a load twice must not change the result
- [Batch vs streaming](batch-vs-streaming.md) — choosing the processing model from the latency need
- [Null handling](null-handling.md) — the traps of missing values in SQL
- [Logging in pipelines](logging-in-pipelines.md) — logs that help at 3 a.m.
- [Data lineage](data-lineage.md) — knowing where each dataset comes from and what it feeds
- [Configuration management](configuration-management.md) — separating code, configuration and secrets
- [Surrogate keys](surrogate-keys.md) — why and how to generate warehouse keys
- [Delivery semantics](delivery-semantics.md) — at-most-once, at-least-once and exactly-once
- [Slowly changing dimensions (type 2)](scd-type-2.md) — keeping history of dimension attributes
- [CI for data projects](ci-for-data-projects.md) — what to run on every pull request
- [Incident runbook](incident-runbook.md) — steps to follow when the pipeline fails
- [Release checklist](release-checklist.md) — steps before shipping a pipeline change
- [Orchestration best practices](orchestration-best-practices.md) — designing DAGs that are easy to operate
