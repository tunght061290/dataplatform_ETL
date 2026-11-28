"""One target table fed by a set of source tables (OpenSpec 011).

A *source set* is a pipeline table whose rows come from several physical
tables — the 64 province copies ``CCS_<X>.DANHBA_DDS_<MMYYYY>`` of one month,
or the one table of a month whose name carries the month — and land in one
target, with the province and the month added as columns on the way in.

The set loads as one SeaTunnel job (K readers, each a UNION ALL of members)
into a staging branch of the Iceberg table, is checked for every member, and
is published by one compare-and-swap of ``main`` that replaces exactly its
periods (or the whole table for a snapshot). Modules:

- ``config``    the configuration stored on ``pipeline_tables.source_set``
- ``periods``   which months a run loads, and what a publish teaches
- ``discovery`` what the source dictionary says the members are
- ``contract``  one column list and one SELECT per member
- ``planner``   all of the above for a run
"""


def lake_namespace() -> str:
    """The Iceberg namespace batch targets land in (every lake pipeline's
    ``sink_database`` is this one)."""
    from app.core.lake_namespaces import ingest_namespace

    return ingest_namespace()
