"""Where a SeaTunnel job that opens source connections may run.

A batch job reading a source over JDBC opens its connections from whichever
Zeta worker holds its reader slots. When some workers have no network route to
a source, such jobs are pinned (``env.tag_filter``) to the workers carrying the
attributes in ``SEATUNNEL_BATCH_TAG_FILTER``. Without the pin, readers placed
on a worker without a route fail with "The Network Adapter could not establish
the connection".
"""
from __future__ import annotations

import json

import structlog

from app.core import config

logger = structlog.get_logger(__name__)


def pin_source_readers(hocon: str) -> str:
    """Pin a source-reading job to the configured workers.

    Returns the config unchanged when no filter is configured. A malformed
    setting fails the submit instead of silently running on any node — the
    unpinned placement is exactly what breaks the readers.
    """
    raw = (config.settings.SEATUNNEL_BATCH_TAG_FILTER or "").strip()
    if not raw:
        return hocon
    tags = json.loads(raw)
    if not isinstance(tags, dict) or not tags or not all(
        isinstance(k, str) and isinstance(v, str) for k, v in tags.items()
    ):
        raise ValueError("SEATUNNEL_BATCH_TAG_FILTER phải là JSON object {tên: giá trị}")
    try:
        document = json.loads(hocon)
    except (TypeError, ValueError):
        logger.warning("source_reader_pin_skipped_non_json_hocon")
        return hocon
    document.setdefault("env", {})["tag_filter"] = tags
    return json.dumps(document, ensure_ascii=False, indent=2)
