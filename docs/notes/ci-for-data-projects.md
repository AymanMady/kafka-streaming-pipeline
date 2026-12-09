# CI for data projects

## Fast checks (every push)

1. Lint and format: `ruff check`, `ruff format --check`, `sqlfluff lint`.
2. Unit tests on transformations with small in-memory datasets.
3. `dbt parse` or `dbt compile` to catch broken references.

## Slower checks (pull requests)

- Start the services with Docker Compose and run an end-to-end pipeline on a
  small sample.
- `dbt build --select state:modified+` against a CI schema to build only the
  changed models and their children.

## Keep it reliable

- Pin tool versions in CI exactly as locally.
- Never point CI at production data or credentials.
- A flaky test is a bug: fix it or remove it, do not retry until green.
