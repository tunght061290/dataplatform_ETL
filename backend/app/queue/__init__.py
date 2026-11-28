"""Arq async queue module.

Fire-and-forget background tasks backed by Redis DB 1. Used by:
- T1.2 Query History → Elasticsearch (fire-and-forget audit log)
- T2.8 Access History → Elasticsearch
- T1.5 Auto-classification cron sweep
- T2.2 AI Copilot post-stream usage logging
- Notifications dispatch (email / Telegram)

Decision rule (see docs/DECISIONS.md):
- Dagster: workloads with materialized assets, DAG > 1 step, or OM lineage.
- Arq:     everything else — fire-and-forget side effects, short cron sweeps,
           request-triggered background work.

See docs/INFRA_01_REDIS_QUEUE_DESIGN.md for full architecture.
"""
