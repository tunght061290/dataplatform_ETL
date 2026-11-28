"""Elasticsearch Index Lifecycle Management (ILM) bootstrap.

Owns index templates + ILM policies for time-series log indices:
- `query-history-*`  — T1.2 SQL query history
- `access-history-*` — T2.8 table-level access log

Lifecycle (production):
  hot 7d → warm 30d → cold 90d → delete

Lifecycle (dev — tune via ES_RETENTION_PROFILE=dev env):
  hot 1d → delete 7d  (small disk on 20GB dev box)

Call `bootstrap_lifecycles()` once at app startup or via CLI. Idempotent —
re-running is safe; ES returns 200 with `acknowledged: true` if policy exists.

Apply via `await bootstrap_lifecycles(es_client)`. The es_client is the
`elasticsearch.AsyncElasticsearch` instance (added in T1.2 with the actual
elasticsearch-py dep).
"""
from __future__ import annotations

import os
from typing import Any

import structlog

logger = structlog.get_logger(__name__)


_PROFILE = os.getenv("ES_RETENTION_PROFILE", "dev").lower()


def _policy_for(profile: str) -> dict[str, Any]:
    """ILM policy phases. `dev` shrinks retention to fit 150GB disk."""
    if profile == "prod":
        return {
            "policy": {
                "phases": {
                    "hot": {
                        "actions": {
                            "rollover": {"max_age": "7d", "max_primary_shard_size": "10gb"}
                        }
                    },
                    "warm": {
                        "min_age": "7d",
                        "actions": {
                            "forcemerge": {"max_num_segments": 1},
                            "set_priority": {"priority": 50},
                        },
                    },
                    "cold": {
                        "min_age": "30d",
                        "actions": {"set_priority": {"priority": 0}},
                    },
                    "delete": {"min_age": "90d", "actions": {"delete": {}}},
                }
            }
        }
    # dev profile — tiny retention
    return {
        "policy": {
            "phases": {
                "hot": {
                    "actions": {"rollover": {"max_age": "1d", "max_primary_shard_size": "500mb"}}
                },
                "delete": {"min_age": "7d", "actions": {"delete": {}}},
            }
        }
    }


_QUERY_HISTORY_MAPPING: dict[str, Any] = {
    "properties": {
        "query_id": {"type": "keyword"},
        "user_id": {"type": "keyword"},
        "role": {"type": "keyword"},
        "warehouse": {"type": "keyword"},
        "status": {"type": "keyword"},
        "started_at": {"type": "date"},
        "ended_at": {"type": "date"},
        "duration_ms": {"type": "long"},
        "rows_returned": {"type": "long"},
        "bytes_scanned": {"type": "long"},
        "sql_text": {"type": "text", "analyzer": "standard"},
        "query_tag": {"type": "keyword"},
        "error_message": {"type": "text"},
    }
}


_ACCESS_HISTORY_MAPPING: dict[str, Any] = {
    "properties": {
        "query_id": {"type": "keyword"},
        "user_id": {"type": "keyword"},
        "role": {"type": "keyword"},
        "tables_accessed": {"type": "keyword"},  # array of FQN strings
        "operation": {"type": "keyword"},  # SELECT / INSERT / UPDATE / DELETE / DDL
        "ts": {"type": "date"},
    }
}


async def bootstrap_lifecycles(es: Any) -> None:
    """Create ILM policies + index templates + initial backing indices.

    `es` is `elasticsearch.AsyncElasticsearch`. Idempotent.
    """
    profile = _PROFILE
    policy = _policy_for(profile)
    logger.info("es_ilm_bootstrap_start", profile=profile)

    for name, mapping in [
        ("query-history", _QUERY_HISTORY_MAPPING),
        ("access-history", _ACCESS_HISTORY_MAPPING),
    ]:
        policy_name = f"{name}-policy"
        template_name = f"{name}-template"
        alias = name

        await es.ilm.put_lifecycle(name=policy_name, body=policy)
        await es.indices.put_index_template(
            name=template_name,
            body={
                "index_patterns": [f"{name}-*"],
                "template": {
                    "settings": {
                        "number_of_shards": 1,
                        "number_of_replicas": 0,
                        "index.lifecycle.name": policy_name,
                        "index.lifecycle.rollover_alias": alias,
                    },
                    "mappings": mapping,
                    "aliases": {alias: {"is_write_index": True}},
                },
            },
        )
        # Bootstrap initial backing index (only if alias doesn't exist).
        exists = await es.indices.exists_alias(name=alias)
        if not exists:
            initial_index = f"{name}-000001"
            await es.indices.create(
                index=initial_index,
                body={
                    "aliases": {alias: {"is_write_index": True}},
                },
            )
            logger.info("es_ilm_initial_index_created", index=initial_index)

    logger.info("es_ilm_bootstrap_done", profile=profile)
