# `src/consumer/order_consumer.py`

> Kafka consumer: reads the `orders` topic, deserialises, validates, prints (or persists).

Reference for the public API of `src/consumer/order_consumer.py` (401 lines),
extracted from the source code: signatures and docstrings.

## Imports

- Third-party: `confluent_kafka`
- Project: `src.common`, `src.common.schemas`
- Standard library: `argparse`, `contextlib`, `dataclasses`, `json`, `logging`, `pathlib`, `signal`, `sys`, `time`, `typing`

## Constants

- `LOG = logging.getLogger('consumer')`

## class `Stats`

| Method | Description |
|---|---|
| `elapsed(self) -> float` | — |

## class `StdoutSink`

Prints the event. The simplest sink: useful to understand what happens.

| Method | Description |
|---|---|
| `__init__(self, verbose: bool=True) -> None` | — |
| `write(self, event: dict[str, Any], meta: dict[str, Any], valid: bool, reasons: list[str]) -> None` | — |
| `flush(self) -> None` | — |
| `close(self) -> None` | — |

## class `PostgresSink`

Writes the raw orders into raw.orders (phase 15).

| Method | Description |
|---|---|
| `__init__(self, batch_size: int=100) -> None` | — |
| `write(self, event: dict[str, Any], meta: dict[str, Any], valid: bool, reasons: list[str]) -> None` | — |
| `flush(self) -> None` | — |
| `close(self) -> None` | — |

## Functions

### `build_consumer`

```python
build_consumer(args: argparse.Namespace) -> Consumer
```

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
python src/consumer/order_consumer.py
```
