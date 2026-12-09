# `src/streaming/transform.py`

> PHASE 10 - Streaming transformations: parse, validate, split.

Reference for the public API of `src/streaming/transform.py` (116 lines),
extracted from the source code: signatures and docstrings.

## Imports

- Third-party: `pyspark`
- Project: `src.common.schemas`

## Constants

- `ERROR_COL = '_errors'`
- `TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"`

## Functions

### `parse_events`

```python
parse_events(raw: DataFrame) -> DataFrame
```

Kafka envelope -> typed columns + event_time.

### `annotate`

```python
annotate(df: DataFrame) -> DataFrame
```

Add ERROR_COL: the array of violated rules, empty when the event is valid.

### `split`

```python
split(df: DataFrame) -> tuple[DataFrame, DataFrame]
```

(valid, invalid). The technical column does not follow the valid rows.

### `to_dlq`

```python
to_dlq(invalid: DataFrame) -> DataFrame
```

Shape the rejects for the orders-invalid topic.
