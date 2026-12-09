# Configuration management

## Principles

- Code is identical in every environment; only configuration changes.
- Configuration comes from **environment variables**, with defaults suited to
  local development.
- Secrets are configuration that must never be committed (see the secrets note).

## Pattern

```python
import os

DB_HOST = os.environ.get("DB_HOST", "localhost")
DB_PORT = int(os.environ.get("DB_PORT", "5432"))
```

Read and validate everything in one module at start-up, and fail fast with a
clear message when a required variable is missing.

## Documenting

Keep an `.env.example` with every variable, a safe default and a one-line
comment. It doubles as documentation and as the starting point for new
environments.
