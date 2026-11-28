"""Arq task definitions.

Each task is `async def name(ctx, ...)` with the first argument being the worker
context dict (initialized in app.queue.worker.startup). Tasks MUST be idempotent
— at-least-once delivery semantics mean retries can re-run the same job.

Pattern for idempotency: derive deterministic document IDs from payload
(see audit_logs.py for example).
"""
