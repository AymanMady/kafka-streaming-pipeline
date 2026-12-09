# `src/producer/order_producer.py`

> Kafka producer: generates e-commerce orders and publishes them to the `orders` topic.

Reference for the public API of `src/producer/order_producer.py` (429 lines),
extracted from the source code: signatures and docstrings.

## Imports

- Third-party: `confluent_kafka`
- Project: `src.common`, `src.common.schemas`
- Standard library: `argparse`, `dataclasses`, `datetime`, `logging`, `pathlib`, `random`, `signal`, `sys`, `time`, `typing`

## Constants

- `LOG = logging.getLogger('producer')`
- `COUNTRIES` (list of 5 items)
- `PRODUCTS` (list of 8 items)

## class `Stats`

Observability counters. These are what answer 'is it actually working?'.

| Method | Description |
|---|---|
| `elapsed(self) -> float` | — |
| `rate(self) -> float` | — |

## class `OrderGenerator`

Generates the events. Kept separate from Kafka so it is testable without a broker (phase 19).

| Method | Description |
|---|---|
| `__init__(self, seed: int \| None=None, invalid_rate: float=0.0, duplicate_rate: float=0.0, late_rate: float=0.0, late_seconds: int=900, first_order_id: int=1, n_customers: int=200) -> None` | — |
| `next_event(self) -> tuple[dict[str, Any], str]` | Return (event, kind) where kind = valid \| invalid \| duplicate \| late |

## Functions

### `build_producer`

```python
build_producer(bootstrap: str, extra: dict[str, Any] | None=None) -> Producer
```

Create the producer with explicit, commented settings.

### `make_delivery_callback`

```python
make_delivery_callback(stats: Stats, verbose: bool)
```

Callback librdkafka runs once the broker has ACKNOWLEDGED (or rejected).

### `run`

```python
run(args: argparse.Namespace) -> int
```

### `parse_args`

```python
parse_args(argv: list[str] | None=None) -> argparse.Namespace
```

## Usage

This module is also a script:

```bash
python src/producer/order_producer.py
```
