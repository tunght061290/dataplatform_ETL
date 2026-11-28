"""Which Iceberg namespaces hold ingested data, in one place.

The platform used to hard-code `raw` as the only ingest namespace (ADR-014).
On 2026-09-27 the Lake moved every ingest target to `raw_daily`, the
namespace name the SingleStore deployment uses, so the namespace is now a
setting (`LAKE_INGEST_NAMESPACE`). `raw` keeps being recognised as an Iceberg
ingest namespace so tables not yet moved, old saved queries and transform SQL
that say `raw.<table>` keep resolving.

Anything that asks "is this schema an Iceberg ingest namespace?" or "where do
new pipelines write?" should ask here, never compare with the literal "raw".
"""
from __future__ import annotations

from app.core.config import settings

# Iceberg-side schemas that are not the ingest layer but still live in the
# Iceberg catalog (DQ forensic tables; pre-ADR-014 medallion names).
_OTHER_ICEBERG_NAMESPACES = ("quarantine", "bronze", "silver")
LEGACY_INGEST_NAMESPACE = "raw"


def ingest_namespace() -> str:
    """Where new pipelines write, and the namespace the catalog lists first."""
    return (settings.LAKE_INGEST_NAMESPACE or LEGACY_INGEST_NAMESPACE).strip()


def ingest_namespaces() -> tuple[str, ...]:
    """The current ingest namespace, then `raw` when that is a different one."""
    current = ingest_namespace()
    if current.lower() == LEGACY_INGEST_NAMESPACE:
        return (current,)
    return (current, LEGACY_INGEST_NAMESPACE)


def is_ingest_namespace(name: str | None) -> bool:
    return (name or "").strip().lower() in {n.lower() for n in ingest_namespaces()}


def is_iceberg_namespace(name: str | None) -> bool:
    """True for any schema that lives in the StarRocks Iceberg catalog."""
    lowered = (name or "").strip().lower()
    return is_ingest_namespace(lowered) or lowered in _OTHER_ICEBERG_NAMESPACES
