"""Per-process resource limits the container defaults get wrong.

Docker hands containers a soft RLIMIT_NOFILE of 1024 (hard 524288 on the Lake
hosts). Every PyIceberg table loaded through the REST catalog carries its own
PyArrow S3 filesystem — an AWS SDK client with worker threads and pooled
sockets, about 13 descriptors each (measured 28/09/2026). The HRM snapshot
loader keeps three open transactions per source table until it publishes, so
38 tables need ~1,500 descriptors; past 1024 every new S3 connection failed
with "curlCode: 7, Couldn't connect to server" and all files of the run
failed at the publishing step (26-27/09/2026).
"""
from __future__ import annotations

import resource

import structlog

logger = structlog.get_logger(__name__)

TARGET_OPEN_FILES = 65536


def raise_open_file_limit(target: int = TARGET_OPEN_FILES) -> int:
    """Raise the soft open-file limit towards ``target`` (never above hard).

    Returns the soft limit in effect afterwards. Never raises: a process that
    cannot change its limit keeps working with the old one.
    """
    try:
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        wanted = target if hard == resource.RLIM_INFINITY else min(target, hard)
        if soft != resource.RLIM_INFINITY and soft < wanted:
            resource.setrlimit(resource.RLIMIT_NOFILE, (wanted, hard))
            logger.info("open_file_limit_raised", previous=soft, current=wanted, hard=hard)
            return wanted
        return soft
    except (ValueError, OSError) as exc:
        logger.warning("open_file_limit_unchanged", error=str(exc))
        return resource.getrlimit(resource.RLIMIT_NOFILE)[0]
