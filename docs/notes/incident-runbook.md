# Incident runbook

## 1. Assess

- Which run, which task, since when? Check the orchestrator UI and logs.
- Is data stale, wrong, or missing? Who is impacted?

## 2. Contain

- Pause downstream publication if wrong data could spread.
- Tell consumers that a fix is in progress.

## 3. Diagnose

- Source issue (late file, schema change, outage)?
- Code issue (recent deploy)? Compare with the last green run.
- Infrastructure (disk full, memory, credentials expired)?

## 4. Fix and recover

- Fix forward or roll back the deploy.
- Re-run the failed interval; the loads are idempotent.
- Re-run the data-quality checks.

## 5. Learn

Write a short post-mortem: timeline, root cause, what will prevent it.
