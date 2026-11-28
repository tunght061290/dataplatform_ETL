"""Give the lake its storage back: overdue refs, expired snapshots, orphan files.

Measured 01/10/2026 on `raw_daily`: 4,020 GB of current data held 4,415 GB
on MinIO after six days of write-audit-publish, and nothing ever reclaimed any
of it:

- every publish tags the snapshot it replaced (`…_rollback`, max age 7 days),
  but PyIceberg 0.11.1 never drops a tag past its age, and `ExpireSnapshots`
  protects every tagged snapshot — so each full load kept its predecessor for
  good (567 tags, e.g. TTS_QLSCDV_XL_YEUCAU: 1.7 GB current, 12 GB stored);
- `ExpireSnapshots` only removes snapshots from the metadata; the files they
  alone referenced stay on MinIO (the REST catalog does not delete them);
- a failed run's files were never committed and nothing lists them (50 GB on
  BSS_TINHCUOC_DBTB_NV);
- the daily expiry schedule itself was STOPPED and had never run.

This module does what Iceberg's own `expireSnapshots` + `deleteOrphanFiles`
do, restricted to what is provably garbage:

1. Tags older than their own `max-ref-age-ms` are dropped (spec semantics: the
   age of the snapshot a ref points at). Staging branches `batch_r_<run>_a_<n>`
   of a run that has ended are dropped too — a writer of a dead run that kept
   committing after the run was abandoned recreates its branch (seen on
   BSS_BCSS_VIEW_DOANHTHU, 30/09), and a branch pins its files.
2. Snapshots older than the cutoff are expired, except ref heads and the last
   few ancestors of `main`. A file is deleted only when an expired snapshot
   referenced it live and no remaining snapshot does, computed from the
   metadata re-read *after* the expiry commit.
3. Files under `<location>/data/` that no snapshot references and that are
   older than a grace period longer than any run are deleted (failed writes).

Nothing is deleted outright: a reclaimed file is moved to
`<bucket>/_gc_quarantine/<YYYYMMDD>/<its key>` and deleted only after
`QUARANTINE_DAYS`; until then copying it back restores it. After each table
the metadata is re-read and any moved file a snapshot still names goes back
at once.

Two tables can point at the same files (a `register_table` restore, a
`…_bak_…` copy sharing a location): the caller passes such tables with
`delete_files=False`, and only their metadata is touched.
"""
from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Optional
from urllib.parse import urlparse

import structlog

logger = structlog.get_logger(__name__)

_STAGING_BRANCH_RE = re.compile(r"^batch_r_([0-9a-f]{32})_a_\d+$")


@dataclass
class GcResult:
    table: str
    tags_dropped: list[str] = field(default_factory=list)
    branches_dropped: list[str] = field(default_factory=list)
    snapshots_expired: int = 0
    files_deleted: int = 0
    bytes_deleted: int = 0
    orphans_deleted: int = 0
    orphan_bytes: int = 0
    restored: int = 0
    error: Optional[str] = None


def _ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def overdue_tags(metadata: Any, now_ms: int) -> list[str]:
    """Tags whose snapshot is older than the tag's own max age."""
    out = []
    for name, ref in metadata.refs.items():
        if str(getattr(ref.snapshot_ref_type, "value", ref.snapshot_ref_type)).lower() != "tag":
            continue
        max_age = getattr(ref, "max_ref_age_ms", None)
        if not max_age:
            continue
        snapshot = metadata.snapshot_by_id(ref.snapshot_id)
        if snapshot is None or snapshot.timestamp_ms + max_age < now_ms:
            out.append(name)
    return out


def dead_staging_branches(
    metadata: Any,
    run_is_open: Callable[[str], bool],
    keep: Iterable[str] = (),
    fresh_after_ms: Optional[int] = None,
) -> list[str]:
    """`batch_r_<run>_a_<n>` branches whose run is no longer open.

    A branch an open publish intent names (``keep``), or whose head is newer
    than ``fresh_after_ms``, is left for the publish healer.
    """
    keep = set(keep)
    out = []
    for name, ref in metadata.refs.items():
        match = _STAGING_BRANCH_RE.match(name)
        if not match or name in keep or run_is_open(match.group(1)):
            continue
        head = metadata.snapshot_by_id(ref.snapshot_id)
        if fresh_after_ms is not None and (head is None or head.timestamp_ms > fresh_after_ms):
            continue
        out.append(name)
    return out


def expirable_snapshot_ids(
    metadata: Any, cutoff_ms: int, retain_last: int, ignored_refs: Iterable[str] = (),
) -> list[int]:
    """Snapshots older than the cutoff that no ref and no recent `main` ancestor holds."""
    ignored = set(ignored_refs)
    protected = {ref.snapshot_id for name, ref in metadata.refs.items() if name not in ignored}
    keep: set[int] = set()
    main = metadata.refs.get("main")
    sid = main.snapshot_id if main is not None else metadata.current_snapshot_id
    while sid is not None and len(keep) < retain_last:
        keep.add(sid)
        snapshot = metadata.snapshot_by_id(sid)
        sid = snapshot.parent_snapshot_id if snapshot is not None else None
    return [
        s.snapshot_id
        for s in metadata.snapshots
        if s.timestamp_ms < cutoff_ms and s.snapshot_id not in protected and s.snapshot_id not in keep
    ]


class _Reach:
    """Files a set of snapshots needs, with each manifest read once."""

    def __init__(self, io: Any) -> None:
        self.io = io
        self._entries: dict[str, list[tuple[str, int]]] = {}
        self.sizes: dict[str, int] = {}

    def files(self, snapshots: Iterable[Any]) -> set[str]:
        out: set[str] = set()
        for snapshot in snapshots:
            if snapshot.manifest_list:
                out.add(snapshot.manifest_list)
            for manifest in snapshot.manifests(self.io):
                out.add(manifest.manifest_path)
                self.sizes.setdefault(manifest.manifest_path, manifest.manifest_length or 0)
                entries = self._entries.get(manifest.manifest_path)
                if entries is None:
                    entries = [
                        (e.data_file.file_path, e.data_file.file_size_in_bytes or 0)
                        for e in manifest.fetch_manifest_entry(self.io, discard_deleted=True)
                    ]
                    self._entries[manifest.manifest_path] = entries
                for path, size in entries:
                    out.add(path)
                    self.sizes.setdefault(path, size)
        return out


QUARANTINE_DIR = "_gc_quarantine"


class FileStore:
    """Lists a table's data files and moves files aside instead of deleting.

    A reclaimed file goes to ``<bucket>/_gc_quarantine/<YYYYMMDD>/<its key>``
    (outside every table location) and is only deleted for good by
    :meth:`purge` after ``QUARANTINE_DAYS``; until then putting it back is a
    copy to the key it came from (:meth:`restore`).
    """

    def __init__(self, day: str, file_root: Optional[str] = None) -> None:
        self.day = day
        # Only for `file://` warehouses (tests): where the quarantine lives.
        self.file_root = file_root
        self._clients: dict[str, Any] = {}

    # -- addressing ---------------------------------------------------------
    @staticmethod
    def _split(path: str) -> tuple[str, str, str]:
        u = urlparse(path)
        return u.scheme, u.netloc, u.path.lstrip("/")

    def _client(self, tbl: Any) -> Any:
        props = tbl.io.properties
        key = props.get("s3.endpoint") or ""
        if key not in self._clients:
            import boto3

            self._clients[key] = boto3.client(
                "s3",
                endpoint_url=props.get("s3.endpoint"),
                aws_access_key_id=props.get("s3.access-key-id"),
                aws_secret_access_key=props.get("s3.secret-access-key"),
                region_name=props.get("client.region", "us-east-1"),
            )
        return self._clients[key]

    def quarantine_path(self, path: str) -> str:
        scheme, netloc, key = self._split(path)
        if scheme == "file":
            if not self.file_root:
                raise ValueError("FileStore cần file_root cho kho file:// ")
            return f"file://{self.file_root}/{QUARANTINE_DIR}/{self.day}{path.removeprefix('file://')}"
        return f"{scheme}://{netloc}/{QUARANTINE_DIR}/{self.day}/{key}"

    # -- operations ---------------------------------------------------------
    def list_data_files(self, tbl: Any) -> Iterable[tuple[str, int, datetime]]:
        """`(path, size, modified)` of every object under `<location>/data/`."""
        location = urlparse(tbl.location().rstrip("/"))
        if location.scheme == "file":
            root = os.path.join(location.path, "data")
            for dirpath, _dirs, names in os.walk(root):
                for name in names:
                    full = os.path.join(dirpath, name)
                    st = os.stat(full)
                    yield f"file://{full}", st.st_size, datetime.fromtimestamp(st.st_mtime, timezone.utc)
            return
        if location.scheme not in ("s3", "s3a"):
            raise ValueError(f"Không liệt kê được kho file kiểu {location.scheme!r}")
        prefix = location.path.lstrip("/") + "/data/"
        s3 = self._client(tbl)
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=location.netloc, Prefix=prefix):
            for obj in page.get("Contents", []):
                yield f"{location.scheme}://{location.netloc}/{obj['Key']}", obj["Size"], obj["LastModified"]

    def _move(self, tbl: Any, src: str, dst: str) -> None:
        if src.startswith("file://"):
            if os.path.exists(src.removeprefix("file://")):
                os.renames(src.removeprefix("file://"), dst.removeprefix("file://"))
            return
        s3 = self._client(tbl)
        _, bucket, key = self._split(src)
        _, dst_bucket, dst_key = self._split(dst)
        try:
            s3.head_object(Bucket=bucket, Key=key)
        except Exception:  # noqa: BLE001 — already gone: nothing to move
            return
        s3.copy({"Bucket": bucket, "Key": key}, dst_bucket, dst_key)
        s3.head_object(Bucket=dst_bucket, Key=dst_key)  # the copy exists before the original goes
        s3.delete_object(Bucket=bucket, Key=key)

    def discard(self, tbl: Any, path: str) -> str:
        dst = self.quarantine_path(path)
        self._move(tbl, path, dst)
        return dst

    def restore(self, tbl: Any, path: str) -> None:
        self._move(tbl, self.quarantine_path(path), path)

    def purge(self, tbl: Any, bucket_uri: str, keep_days: int, now: datetime) -> tuple[int, int]:
        """Delete quarantined files older than ``keep_days``; returns (files, bytes)."""
        from datetime import timedelta

        oldest_kept = (now - timedelta(days=keep_days)).strftime("%Y%m%d")
        scheme, bucket, _ = self._split(bucket_uri)
        count = total = 0
        if scheme == "file":
            root = os.path.join(bucket_uri.removeprefix("file://"), QUARANTINE_DIR)
            if not os.path.isdir(root):
                return 0, 0
            import shutil

            for day in sorted(os.listdir(root)):
                if day < oldest_kept:
                    for dirpath, _d, names in os.walk(os.path.join(root, day)):
                        for name in names:
                            count += 1
                            total += os.path.getsize(os.path.join(dirpath, name))
                    shutil.rmtree(os.path.join(root, day))
            return count, total
        s3 = self._client(tbl)
        paginator = s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=f"{QUARANTINE_DIR}/", Delimiter="/"):
            for common in page.get("CommonPrefixes", []):
                day = common["Prefix"].split("/")[1]
                if not (day.isdigit() and day < oldest_kept):
                    continue
                for inner in paginator.paginate(Bucket=bucket, Prefix=common["Prefix"]):
                    keys = inner.get("Contents", [])
                    for obj in keys:
                        count += 1
                        total += obj["Size"]
                    for i in range(0, len(keys), 1000):
                        s3.delete_objects(Bucket=bucket, Delete={
                            "Objects": [{"Key": o["Key"]} for o in keys[i:i + 1000]], "Quiet": True,
                        })
        return count, total


def _discard_all(
    store: Optional["FileStore"], tbl: Any, paths: Iterable[str], sizes: dict[str, int], dry_run: bool,
    moved: list[str],
) -> tuple[int, int]:
    count = total = 0
    for path in sorted(paths):
        if not dry_run:
            if store is None:
                raise ValueError("Cần nơi cách ly file trước khi dọn thật")
            store.discard(tbl, path)
            moved.append(path)
        count += 1
        total += sizes.get(path, 0)
    return count, total


def expire_snapshots(tbl: Any, ids: Iterable[int]) -> None:
    """Expire ``ids`` in one commit carrying one ``remove-snapshots`` update per id.

    A REST server before Iceberg 1.9 rejects an update that names more than one
    snapshot ("Expected one value", ``MetadataUpdateParser.readRemoveSnapshots``):
    the lake's 1.6.0 server failed 76 of 133 tables a night this way (18–23/10),
    while PyIceberg 0.11.1 puts every id into a single update. One update per id
    is what Iceberg's Java client sends, and every server version accepts it.
    """
    from pyiceberg.table.update import RemoveSnapshotsUpdate

    expire = tbl.maintenance.expire_snapshots().by_ids(list(ids))  # refuses ref heads
    updates, requirements = expire._commit()
    split: list[Any] = []
    for update in updates:
        if isinstance(update, RemoveSnapshotsUpdate):
            split.extend(RemoveSnapshotsUpdate(snapshot_ids=[sid]) for sid in sorted(update.snapshot_ids))
        else:
            split.append(update)
    expire._transaction._apply(tuple(split), requirements)


def collect_garbage(
    load: Callable[[], Any],
    *,
    name: str,
    now: datetime,
    cutoff: datetime,
    orphan_before: Optional[datetime],
    retain_last: int,
    run_is_open: Callable[[str], bool],
    keep_branches: Iterable[str] = (),
    branch_fresh_after: Optional[datetime] = None,
    delete_files: bool = True,
    dry_run: bool = False,
    store: Optional[FileStore] = None,
    lister: Optional[Callable[[Any], Iterable[tuple[str, int, datetime]]]] = None,
) -> GcResult:
    """Reclaim one table. ``orphan_before=None`` skips the orphan pass.

    Files are moved into ``store``'s quarantine, never deleted here. After the
    table's last change its metadata is re-read, and any moved file a
    remaining snapshot still names is moved straight back (``restored``).
    """
    result = GcResult(table=name)
    store = store or FileStore(now.strftime("%Y%m%d"))
    lister = lister or store.list_data_files
    moved: list[str] = []
    tbl = load()

    # 1. Refs that only pin garbage.
    result.tags_dropped = overdue_tags(tbl.metadata, _ms(now))
    result.branches_dropped = dead_staging_branches(
        tbl.metadata, run_is_open, keep_branches,
        _ms(branch_fresh_after) if branch_fresh_after is not None else None,
    )
    dropped_refs = result.tags_dropped + result.branches_dropped
    if dropped_refs and not dry_run:
        manage = tbl.manage_snapshots()
        for tag in result.tags_dropped:
            manage = manage.remove_tag(tag)
        for branch in result.branches_dropped:
            manage = manage.remove_branch(branch)
        manage.commit()
        tbl = load()
        dropped_refs = []

    # 2. Expire, then delete what only the expired snapshots needed.
    ids = expirable_snapshot_ids(tbl.metadata, _ms(cutoff), retain_last, ignored_refs=dropped_refs)
    reach = _Reach(tbl.io)
    if ids:
        expired = [tbl.metadata.snapshot_by_id(i) for i in ids]
        before = reach.files(expired) if delete_files else set()
        if not dry_run:
            expire_snapshots(tbl, ids)
            tbl = load()
        expired_ids = set(ids)
        remaining = [s for s in tbl.metadata.snapshots if s.snapshot_id not in expired_ids]
        result.snapshots_expired = len(ids)
        if delete_files:
            garbage = before - reach.files(remaining)
            result.files_deleted, result.bytes_deleted = _discard_all(
                store, tbl, garbage, reach.sizes, dry_run, moved,
            )

    # 3. Files no snapshot has ever committed (a failed write), past the grace.
    if delete_files and orphan_before is not None:
        referenced = reach.files(tbl.metadata.snapshots)
        data_prefix = tbl.location().rstrip("/") + "/data/"
        expected = {p for p in referenced if p.startswith(data_prefix)}
        listed: set[str] = set()
        sizes: dict[str, int] = {}
        orphans = []
        for path, size, modified in lister(tbl):
            listed.add(path)
            if path not in referenced and modified < orphan_before:
                orphans.append(path)
                sizes[path] = size
        missing = expected - listed
        if missing:
            # The listing spells paths differently from the manifests (or a
            # committed file is gone): every file would look unreferenced.
            result.error = (
                f"Bỏ qua dọn file mồ côi: {len(missing)} file đang dùng không thấy trong danh sách "
                f"kho, ví dụ {sorted(missing)[0]}"
            )
        else:
            result.orphans_deleted, result.orphan_bytes = _discard_all(
                store, tbl, orphans, sizes, dry_run, moved,
            )

    # 4. Prove it: nothing moved aside may still be needed. A concurrent
    # commit or a bug here would surface as a moved file a snapshot names.
    if moved:
        tbl = load()
        try:
            still_needed = set(moved) & _Reach(tbl.io).files(tbl.metadata.snapshots)
        except Exception as exc:  # noqa: BLE001 — a moved manifest makes the table unreadable
            # The check itself cannot run, so nothing is proven: put it all back.
            still_needed = set(moved)
            result.error = f"Không kiểm lại được bảng sau khi dọn ({type(exc).__name__}); đã trả lại mọi file."
        for path in sorted(still_needed):
            store.restore(tbl, path)
        result.restored = len(still_needed)
        if still_needed and not result.error:
            result.error = (
                f"Đã trả lại {len(still_needed)} file vẫn còn được snapshot dùng "
                f"(ví dụ {sorted(still_needed)[0]}); cần xem lại trước lần dọn sau."
            )
    return result


def shared_locations(locations: dict[str, str]) -> set[str]:
    """Tables whose location equals or nests inside another table's."""
    items = sorted((loc.rstrip("/"), name) for name, loc in locations.items() if loc)
    shared: set[str] = set()
    for i, (loc_a, name_a) in enumerate(items):
        for loc_b, name_b in items[i + 1:]:
            if loc_b == loc_a or loc_b.startswith(loc_a + "/"):
                shared.update((name_a, name_b))
            elif not loc_b.startswith(loc_a):
                break
    return shared


# ─── The daily pass over the tables lake batch pipelines own ───────────────

# Snapshots younger than this stay (time travel, `FOR VERSION AS OF`); the
# rollback tags carry the same 7 days.
RETAIN_DAYS = 7
# Recent `main` ancestors kept whatever their age.
RETAIN_LAST = 5
# A file nothing references is a failed write only once no run could still be
# writing it: the longest batch run measured is ~12 h, a zombie job aside.
ORPHAN_GRACE_HOURS = 72
# A staging branch of an ended run is left this long for the publish healer.
STAGING_BRANCH_GRACE_HOURS = 6
# Reclaimed files wait this long in quarantine before they are deleted.
QUARANTINE_DAYS = 7

_OPEN_RUN = ("pending", "queued", "running", "canceling")
_OPEN_INTENT = ("pending", "base_moved", "published")


async def _ownership() -> tuple[list[tuple[str, str]], set[str], set[str], set[str]]:
    """Owned `(namespace, table)`, pipelines with an open run, open run ids
    (hex), branches an open publish intent still needs."""
    import asyncpg

    from orchestration.assets._pipeline_run_db import asyncpg_dsn

    conn = await asyncpg.connect(asyncpg_dsn())
    try:
        tables = await conn.fetch(
            """
            SELECT p.sink_database AS ns, pt.sink_table, pt.sink_version, p.id::text AS pipeline_id
            FROM pipelines p JOIN pipeline_tables pt ON pt.pipeline_id = p.id
            WHERE p.pipeline_type = 'batch'
            """
        )
        runs = await conn.fetch(
            "SELECT id::text AS id, pipeline_id::text AS pipeline_id FROM pipeline_runs "
            "WHERE status = ANY($1::text[])",
            list(_OPEN_RUN),
        )
        intents = await conn.fetch(
            "SELECT candidate_table FROM batch_publish_intents WHERE phase = ANY($1::text[])",
            list(_OPEN_INTENT),
        )
    finally:
        await conn.close()
    busy = {r["pipeline_id"] for r in runs}
    owned: list[tuple[str, str]] = []
    for row in tables:
        if row["pipeline_id"] in busy:
            continue
        names = {row["sink_table"]}
        if (row["sink_version"] or 1) > 1:
            names.add(f"{row['sink_table']}_v{row['sink_version']}")
        owned.extend((row["ns"], name) for name in names)
    return (
        sorted(set(owned)),
        busy,
        {r["id"].replace("-", "") for r in runs},
        {r["candidate_table"] for r in intents},
    )


def catalog_locations(catalog: Any, warn: Callable[[str], None]) -> dict[str, str]:
    """Location of every table the catalog lists, to spot shared ones."""
    out: dict[str, str] = {}
    for ns in catalog.list_namespaces():
        for ident in catalog.list_tables(ns):
            name = ".".join(ident)
            try:
                out[name] = catalog.load_table(ident).location()
            except Exception as exc:  # noqa: BLE001 — a broken table cannot share live files
                warn(f"iceberg_gc: không đọc được {name}: {str(exc)[:160]}")
    return out


def run_owned_tables_gc(
    *, info: Callable[[str], None], warn: Callable[[str], None],
    dry_run: bool = False, only: Optional[set[str]] = None,
) -> dict[str, Any]:
    import asyncio
    from datetime import timedelta

    from app.integrations.iceberg_client import get_iceberg_catalog

    now = datetime.now(timezone.utc)
    owned, busy, open_runs, open_branches = asyncio.run(_ownership())
    if only:
        owned = [t for t in owned if t[1] in only or f"{t[0]}.{t[1]}" in only]
    catalog = get_iceberg_catalog()
    locations = catalog_locations(catalog, warn)
    shared = shared_locations(locations)
    store = FileStore(now.strftime("%Y%m%d"))

    # Files quarantined more than QUARANTINE_DAYS ago go for good.
    purged = (0, 0)
    first = next((t for t in owned if f"{t[0]}.{t[1]}" in locations), None)
    if first is not None and not dry_run:
        tbl = catalog.load_table(first)
        loc = urlparse(tbl.location())
        purged = store.purge(tbl, f"{loc.scheme}://{loc.netloc}", QUARANTINE_DAYS, now)

    results: list[GcResult] = []
    for ns, table in owned:
        name = f"{ns}.{table}"
        if name not in locations:
            continue

        def load(ns=ns, table=table):
            return catalog.load_table((ns, table))

        try:
            result = collect_garbage(
                load, name=name, now=now,
                cutoff=now - timedelta(days=RETAIN_DAYS),
                orphan_before=now - timedelta(hours=ORPHAN_GRACE_HOURS),
                retain_last=RETAIN_LAST,
                run_is_open=open_runs.__contains__,
                keep_branches=open_branches,
                branch_fresh_after=now - timedelta(hours=STAGING_BRANCH_GRACE_HOURS),
                delete_files=name not in shared,
                dry_run=dry_run,
                store=store,
            )
        except Exception as exc:  # noqa: BLE001 — one table must not stop the rest
            result = GcResult(table=name, error=f"{type(exc).__name__}: {str(exc)[:300]}")
        results.append(result)
        if result.error:
            warn(f"iceberg_gc {name}: {result.error}")
        if result.tags_dropped or result.branches_dropped or result.snapshots_expired or result.orphans_deleted:
            info(
                f"iceberg_gc {name}: tag={len(result.tags_dropped)} nhánh={len(result.branches_dropped)} "
                f"snapshot={result.snapshots_expired} file={result.files_deleted} "
                f"({result.bytes_deleted / 1024 ** 3:.2f} GB) mồ côi={result.orphans_deleted} "
                f"({result.orphan_bytes / 1024 ** 3:.2f} GB)"
            )
    summary = {
        "dry_run": dry_run,
        "tables": len(results),
        "skipped_busy_pipelines": len(busy),
        "shared_location_tables": sorted(shared & {f"{ns}.{t}" for ns, t in owned}),
        "tags_dropped": sum(len(r.tags_dropped) for r in results),
        "branches_dropped": sum(len(r.branches_dropped) for r in results),
        "snapshots_expired": sum(r.snapshots_expired for r in results),
        "files_deleted": sum(r.files_deleted for r in results),
        "gb_deleted": round(sum(r.bytes_deleted for r in results) / 1024 ** 3, 2),
        "orphans_deleted": sum(r.orphans_deleted for r in results),
        "orphan_gb": round(sum(r.orphan_bytes for r in results) / 1024 ** 3, 2),
        "restored": sum(r.restored for r in results),
        "quarantine": f"{QUARANTINE_DIR}/{store.day}/ (xoá hẳn sau {QUARANTINE_DAYS} ngày)",
        "purged_files": purged[0],
        "purged_gb": round(purged[1] / 1024 ** 3, 2),
        "failed": [r.table for r in results if r.error],
    }
    info(f"iceberg_gc xong: {summary}")
    return summary


if __name__ == "__main__":
    import argparse
    import json

    parser = argparse.ArgumentParser(description="Dọn dung lượng các bảng Iceberg do pipeline batch sở hữu.")
    parser.add_argument("--apply", action="store_true", help="Xoá thật (mặc định chỉ đếm).")
    parser.add_argument("--table", action="append", help="Chỉ bảng này (lặp lại được).")
    args = parser.parse_args()
    out = run_owned_tables_gc(
        info=print, warn=lambda m: print("WARN", m),
        dry_run=not args.apply, only=set(args.table) if args.table else None,
    )
    print(json.dumps(out, ensure_ascii=False, indent=2))
