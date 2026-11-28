"""Iceberg side of the batch write-audit-publish. Synchronous: PyIceberg's REST
calls block, so the async layer (`_iceberg_publish`) runs these in a thread.

A batch write into a table that already serves data never lands on ``main``.
The run forks a branch off ``main`` and prepares it for the load — emptied for
a full load, the reloaded range deleted for a range reload, as-is for a plain
append — and SeaTunnel commits to that branch
(``iceberg.table.commit-branch``). Readers keep seeing ``main`` the whole time.
Publishing is one compare-and-swap of the ``main`` reference onto the branch
head: PyIceberg sends ``AssertRefSnapshotId(main)`` with it, so a ``main`` that
moved since the fork is refused by the catalog instead of being overwritten.

Branch names come from `app.services.batch.wap_branch` (never user input).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional

import structlog

from app.integrations.iceberg_client import get_iceberg_catalog
from orchestration.assets._iceberg_bounded_delete import bounded_delete
from app.services.batch.wap_branch import (
    AttemptBranchIdentity,
    WAPBranchClient,
    WAPStateError,
)

logger = structlog.get_logger(__name__)

# How long the pre-publish snapshot of a replaced table stays tagged, so an
# operator can compare with `FOR VERSION AS OF '<tag>'` or roll back.
ROLLBACK_TAG_MAX_AGE_MS = 7 * 24 * 3600 * 1000
_MAX_LINEAGE_STEPS = 100_000


def identity_for(run_id: str) -> AttemptBranchIdentity:
    return AttemptBranchIdentity.make(str(run_id).replace("-", ""), 1)


def rollback_tag_for(run_id: str) -> str:
    return f"{identity_for(run_id).branch_name}_rollback"


def _load(namespace: str, table: str):
    return get_iceberg_catalog().load_table((namespace, table))


def _operation(snapshot) -> str:
    op = (snapshot.summary.operation if snapshot.summary else None) or ""
    return str(getattr(op, "value", op)).lower()


def _summary_int(snapshot, key: str) -> Optional[int]:
    raw = (snapshot.summary or {}).get(key) if snapshot is not None else None
    try:
        return int(raw) if raw is not None else None
    except (TypeError, ValueError):
        return None


def _range_rows(namespace: str, table: str, snapshot_id: int, predicate: str) -> int:
    """Rows of ``predicate`` in one snapshot, counted by StarRocks.

    Runs on the worker thread `fork` is called on, which has no event loop.
    """
    import asyncio

    from orchestration.assets._iceberg_publish_verify import _starrocks_count

    return asyncio.run(_starrocks_count(namespace, table, int(snapshot_id), predicate))


def fork(
    namespace: str,
    table: str,
    *,
    run_id: str,
    kind: str,
    range_slice: Any = None,
    zone: Optional[str] = None,
) -> Optional[dict[str, Any]]:
    """Fork and prepare the staging branch; None when nothing needs protecting.

    A table that does not exist yet, or has never committed, has no readers to
    protect and loads straight into ``main`` as before.
    """
    from pyiceberg.exceptions import NoSuchTableError
    from pyiceberg.expressions import AlwaysTrue

    try:
        tbl = _load(namespace, table)
    except NoSuchTableError:
        return None
    client = WAPBranchClient(tbl)
    base = client.get_main_head()
    if base is None:
        return None
    identity = identity_for(run_id)
    # A redelivery of the same run starts from a fresh branch: nothing the
    # earlier attempt wrote may be published by this one.
    client.reset_branch(identity=identity, base_snapshot_id=base)
    delete_filter = None
    predicate = None
    if kind == "full":
        delete_filter = AlwaysTrue()
    elif kind in ("range", "source_set"):
        # A source set's scope is its period values, or the whole table for a
        # snapshot (`_iceberg_range.iceberg_filter`).
        from orchestration.assets._iceberg_range import iceberg_filter, starrocks_predicate

        delete_filter = iceberg_filter(range_slice, tbl.schema(), zone)
        predicate = starrocks_predicate(range_slice, tbl.schema())
        # [2026-10-19] A slice the table does not hold yet — the usual monthly
        # load of a new period — has nothing to delete. PyIceberg cannot tell
        # that from files written without column bounds (the adopted Spark
        # copies: all 542 files of BSS_TINHCUOC_DBTB), so its copy-on-write
        # delete read every file into memory to filter them: 14 GB, the host
        # OOM-killed the run (19/10 15:59, also 04/10). StarRocks answers the
        # same question with one column scan; `check_range_fork` then holds the
        # branch to "kept = total - 0" as for any range.
        if _range_rows(namespace, table, base, predicate) == 0:
            delete_filter = None
    if delete_filter is not None:
        # Not `tbl.delete`: PyIceberg reads every touched file whole, and the
        # adopted history files hold years each (~10 GB a run, host OOM-killed
        # four times on 20/10/2026). See _iceberg_bounded_delete.
        stats = bounded_delete(
            tbl,
            delete_filter,
            snapshot_properties={"dp.run-id": run_id, "dp.operation": f"wap-{kind}-prepare"},
            branch=identity.branch_name,
        )
        logger.info("wap_fork_delete", table=f"{namespace}.{table}", kind=kind, **vars(stats))
    tbl.refresh()
    fork_id = WAPBranchClient(tbl).get_branch_head(identity.branch_name)
    if fork_id is None:
        raise WAPStateError(f"Nhánh {identity.branch_name} biến mất ngay sau khi tạo")
    left = _summary_int(tbl.snapshot_by_id(fork_id), "total-records")
    if kind == "full" and left not in (None, 0):
        raise WAPStateError(f"Nhánh nạp lại toàn bộ còn {left} dòng sau khi làm rỗng")
    return {
        "branch": identity.branch_name,
        "base_snapshot_id": base,
        "fork_snapshot_id": fork_id,
        "base_total_records": _summary_int(tbl.current_snapshot(), "total-records"),
        "kept_records": left,
        "range_predicate": predicate,
    }


@dataclass(frozen=True)
class BranchEvidence:
    head: int
    main: Optional[int]
    added: int
    commits: int
    foreign_operations: tuple[str, ...]
    head_total: Optional[int]


def evidence(namespace: str, table: str, branch: str, fork_snapshot_id: int) -> BranchEvidence:
    """What the load put on the branch: the commits after the fork, summed."""
    tbl = _load(namespace, table)
    ref = tbl.refs().get(branch)
    if ref is None:
        raise WAPStateError(f"Không còn nhánh {branch}")
    added, commits, foreign = 0, 0, []
    snapshot_id: Optional[int] = ref.snapshot_id
    while snapshot_id != fork_snapshot_id:
        snapshot = tbl.snapshot_by_id(snapshot_id) if snapshot_id is not None else None
        if snapshot is None or commits >= _MAX_LINEAGE_STEPS:
            raise WAPStateError(f"Nhánh {branch} không nối về điểm tách {fork_snapshot_id}")
        if _operation(snapshot) != "append":
            foreign.append(_operation(snapshot) or "?")
        added += _summary_int(snapshot, "added-records") or 0
        commits += 1
        snapshot_id = snapshot.parent_snapshot_id
    main = tbl.current_snapshot()
    return BranchEvidence(
        head=ref.snapshot_id,
        main=main.snapshot_id if main else None,
        added=added,
        commits=commits,
        foreign_operations=tuple(foreign),
        head_total=_summary_int(tbl.snapshot_by_id(ref.snapshot_id), "total-records"),
    )


def publish(
    namespace: str, table: str, *, run_id: str, base_snapshot_id: int, verified_head: int,
) -> str:
    """Move ``main`` onto the verified branch head. Returns what happened."""
    tbl = _load(namespace, table)
    client = WAPBranchClient(tbl)
    identity = identity_for(run_id)
    main = client.get_main_head()
    if main == verified_head:
        return "already_published"
    head = client.get_branch_head(identity.branch_name)
    if head != verified_head:
        raise WAPStateError(f"Nhánh đã đổi sau khi kiểm ({head} ≠ {verified_head})")
    # Raises WAPStateError on a stale base, and the catalog refuses the commit
    # (CommitFailedException) if main moved after this handle was loaded.
    client.fast_forward_main(identity=identity, expected_base_main=base_snapshot_id)
    return "published"


def main_head(namespace: str, table: str) -> Optional[int]:
    from pyiceberg.exceptions import NoSuchTableError

    try:
        return WAPBranchClient(_load(namespace, table)).get_main_head()
    except NoSuchTableError:
        return None


def finish(
    namespace: str,
    table: str,
    *,
    branch: Optional[str],
    tag: Optional[str] = None,
    tag_snapshot_id: Optional[int] = None,
    drop_tag: Optional[str] = None,
) -> None:
    """Tidy refs in one commit: drop the branch, tag the replaced snapshot."""
    from pyiceberg.exceptions import NoSuchTableError

    try:
        tbl = _load(namespace, table)
    except NoSuchTableError:
        return
    refs = tbl.refs()
    manage = tbl.manage_snapshots()
    changed = False
    if tag and tag_snapshot_id and tag not in refs and tbl.snapshot_by_id(tag_snapshot_id):
        manage = manage.create_tag(tag_snapshot_id, tag, max_ref_age_ms=ROLLBACK_TAG_MAX_AGE_MS)
        changed = True
    if branch and branch in refs:
        manage = manage.remove_branch(branch)
        changed = True
    if drop_tag and drop_tag in refs:
        manage = manage.remove_tag(drop_tag)
        changed = True
    if changed:
        manage.commit()
