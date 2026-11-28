"""The lake reclaims what only expired snapshots, overdue tags, dead staging
branches and failed writes hold — and nothing a remaining snapshot reads.

01/10/2026: 567 rollback tags were never dropped (PyIceberg does not enforce
`max-ref-age-ms`), expiry never deleted a file, and the expiry schedule was
STOPPED, so MinIO kept every full load's predecessor for good.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

from orchestration.assets import _iceberg_gc as gc

SCHEMA = Schema(
    NestedField(1, "ID", LongType(), required=False),
    NestedField(2, "NAME", StringType(), required=False),
)
ARROW = pa.schema([pa.field("ID", pa.int64()), pa.field("NAME", pa.string())])
NEVER_OPEN = lambda _run: False  # noqa: E731


@pytest.fixture
def catalog(tmp_path):
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    cat.create_namespace("raw_daily")
    return cat


def _rows(*ids):
    return pa.Table.from_pydict({"ID": list(ids), "NAME": [f"n{i}" for i in ids]}, schema=ARROW)


def _table(catalog, name="T"):
    return catalog.create_table(("raw_daily", name), schema=SCHEMA, properties={"format-version": "2"})


def _data_files(tbl):
    return set(tbl.inspect.files().column("file_path").to_pylist())


def _exists(path):
    return os.path.exists(path.removeprefix("file://"))


def _store(catalog):
    root = catalog.properties["warehouse"].removeprefix("file://")
    return gc.FileStore("20261002", file_root=root)


def _gc(catalog, name="T", *, days_later=8, **kw):
    now = datetime.now(timezone.utc) + timedelta(days=days_later)
    params = dict(
        name=name, now=now, cutoff=now - timedelta(days=7), orphan_before=None,
        retain_last=1, run_is_open=NEVER_OPEN, store=_store(catalog),
    )
    params.update(kw)
    return gc.collect_garbage(lambda: catalog.load_table(("raw_daily", name)), **params)


def _full_load(tbl, *ids):
    """What a WAP full load leaves behind: the replaced snapshot tagged for 7 days."""
    replaced = tbl.current_snapshot().snapshot_id
    tbl.overwrite(_rows(*ids))
    tbl.manage_snapshots().create_tag(replaced, f"batch_r_{'a' * 32}_a_1_rollback",
                                      max_ref_age_ms=7 * 24 * 3600 * 1000).commit()


def test_a_full_load_predecessor_is_freed_once_its_rollback_week_is_over(catalog):
    tbl = _table(catalog)
    tbl.append(_rows(1, 2))
    old_files = _data_files(tbl)
    _full_load(tbl, 3, 4)
    tbl = catalog.load_table(("raw_daily", "T"))
    new_files = _data_files(tbl)

    result = _gc(catalog)

    assert result.tags_dropped == [f"batch_r_{'a' * 32}_a_1_rollback"]
    assert result.snapshots_expired >= 1
    assert all(not _exists(p) for p in old_files)
    assert all(_exists(p) for p in new_files)
    tbl = catalog.load_table(("raw_daily", "T"))
    assert sorted(tbl.scan().to_arrow().column("ID").to_pylist()) == [3, 4]


def test_within_the_rollback_week_nothing_is_touched(catalog):
    tbl = _table(catalog)
    tbl.append(_rows(1, 2))
    old_files = _data_files(tbl)
    _full_load(tbl, 3, 4)

    result = _gc(catalog, days_later=1)

    assert result.tags_dropped == [] and result.snapshots_expired == 0
    assert all(_exists(p) for p in old_files)


def test_a_file_a_remaining_snapshot_still_reads_is_kept(catalog):
    tbl = _table(catalog)
    tbl.append(_rows(1))
    first = _data_files(tbl)
    tbl.append(_rows(2))  # the second snapshot still reads the first file

    result = _gc(catalog)

    assert result.snapshots_expired == 1 and result.files_deleted >= 1  # manifest list only
    assert all(_exists(p) for p in first)
    tbl = catalog.load_table(("raw_daily", "T"))
    assert sorted(tbl.scan().to_arrow().column("ID").to_pylist()) == [1, 2]


def test_each_expired_snapshot_is_its_own_update_in_one_commit(catalog, monkeypatch):
    # The lake's REST server (Iceberg 1.6.0) rejects a remove-snapshots update
    # naming more than one id; it accepts many single-id updates in one commit.
    from pyiceberg.table.update import RemoveSnapshotsUpdate

    tbl = _table(catalog)
    for i in range(4):
        tbl.append(_rows(i))
    commits = []
    real = catalog.commit_table

    def commit_table(table, requirements, updates):
        removals = [u for u in updates if isinstance(u, RemoveSnapshotsUpdate)]
        if removals:
            commits.append([list(u.snapshot_ids) for u in removals])
            if any(len(u.snapshot_ids) != 1 for u in removals):
                raise ValueError("Invalid set of snapshot ids to remove. Expected one value")
        return real(table, requirements, updates)

    monkeypatch.setattr(catalog, "commit_table", commit_table)

    result = _gc(catalog)

    assert result.snapshots_expired == 3 and result.error is None
    assert len(commits) == 1 and len(commits[0]) == 3
    tbl = catalog.load_table(("raw_daily", "T"))
    assert len(tbl.metadata.snapshots) == 1
    assert sorted(tbl.scan().to_arrow().column("ID").to_pylist()) == [0, 1, 2, 3]


def test_a_shared_location_only_loses_metadata(catalog):
    tbl = _table(catalog)
    tbl.append(_rows(1))
    old_files = _data_files(tbl)
    _full_load(tbl, 2)

    result = _gc(catalog, delete_files=False)

    assert result.snapshots_expired >= 1 and result.files_deleted == 0
    assert all(_exists(p) for p in old_files)


def test_dry_run_counts_and_changes_nothing(catalog):
    tbl = _table(catalog)
    tbl.append(_rows(1))
    old_files = _data_files(tbl)
    _full_load(tbl, 2)
    before = catalog.load_table(("raw_daily", "T")).metadata

    result = _gc(catalog, dry_run=True)

    assert result.tags_dropped and result.snapshots_expired >= 1 and result.files_deleted >= 1
    after = catalog.load_table(("raw_daily", "T")).metadata
    assert after.refs == before.refs and len(after.snapshots) == len(before.snapshots)
    assert all(_exists(p) for p in old_files)


def test_a_failed_write_is_removed_after_the_grace_and_not_before(catalog):
    tbl = _table(catalog)
    tbl.append(_rows(1))
    live = _data_files(tbl)
    data_dir = os.path.dirname(next(iter(live)).removeprefix("file://"))
    stale = os.path.join(data_dir, "failed-old.parquet")
    fresh = os.path.join(data_dir, "failed-new.parquet")
    for path in (stale, fresh):
        with open(path, "wb") as fh:
            fh.write(b"x" * 10)
    old = (datetime.now(timezone.utc) - timedelta(days=5)).timestamp()
    os.utime(stale, (old, old))

    result = _gc(catalog, days_later=0,
                 orphan_before=datetime.now(timezone.utc) - timedelta(hours=72))

    assert result.orphans_deleted == 1 and result.orphan_bytes == 10
    assert not os.path.exists(stale) and os.path.exists(fresh)
    assert all(_exists(p) for p in live)


def test_orphans_are_left_alone_when_the_listing_does_not_match_the_manifests(catalog):
    """A listing spelling paths differently would make every file look unreferenced."""
    tbl = _table(catalog)
    tbl.append(_rows(1))
    live = _data_files(tbl)

    def lister(t):
        for path in live:
            yield path.replace("file://", "file:///mnt"), 1, datetime(2020, 1, 1, tzinfo=timezone.utc)

    result = _gc(catalog, days_later=0, lister=lister,
                 orphan_before=datetime.now(timezone.utc))

    assert result.orphans_deleted == 0 and result.error
    assert all(_exists(p) for p in live)


@pytest.mark.parametrize("open_run,intent,fresh,dropped", [
    (False, False, False, True),   # dead run, nothing needs it
    (True, False, False, False),   # the run is still going
    (False, True, False, False),   # the publish healer still needs it
    (False, False, True, False),   # too fresh: the healer has not looked yet
])
def test_a_staging_branch_of_an_ended_run_is_dropped(catalog, open_run, intent, fresh, dropped):
    tbl = _table(catalog)
    tbl.append(_rows(1))
    branch = f"batch_r_{'b' * 32}_a_1"
    tbl.manage_snapshots().create_branch(tbl.current_snapshot().snapshot_id, branch).commit()
    tbl = catalog.load_table(("raw_daily", "T"))
    tbl.append(_rows(2), branch=branch)

    now = datetime.now(timezone.utc)
    result = _gc(
        catalog, days_later=0,
        run_is_open=lambda run: open_run and run == "b" * 32,
        keep_branches={branch} if intent else (),
        branch_fresh_after=now - timedelta(hours=1) if fresh else now + timedelta(hours=1),
    )

    refs = catalog.load_table(("raw_daily", "T")).metadata.refs
    assert (branch not in refs) is dropped
    assert (result.branches_dropped == [branch]) is dropped
    assert "main" in refs


def test_shared_locations():
    assert gc.shared_locations({
        "staging.A": "s3://iceberg/staging/A",
        "staging.A_bak": "s3://iceberg/staging/A",
        "raw_daily.AB": "s3://iceberg/raw_daily/AB",
        "raw_daily.A": "s3://iceberg/raw_daily/A",
        "x.NESTED": "s3://iceberg/raw_daily/A/inner",
    }) == {"staging.A", "staging.A_bak", "raw_daily.A", "x.NESTED"}


def test_overdue_tags_follow_the_tag_age_not_the_run_age(catalog):
    tbl = _table(catalog)
    tbl.append(_rows(1))
    sid = tbl.current_snapshot().snapshot_id
    tbl.manage_snapshots().create_tag(sid, "short", max_ref_age_ms=1000).create_tag(sid, "forever").commit()
    meta = catalog.load_table(("raw_daily", "T")).metadata
    later = tbl.current_snapshot().timestamp_ms + 5000
    assert gc.overdue_tags(meta, later) == ["short"]


def test_reclaimed_files_wait_in_quarantine_and_can_be_put_back(catalog):
    tbl = _table(catalog)
    tbl.append(_rows(1, 2))
    old_files = _data_files(tbl)
    _full_load(tbl, 3)
    store = _store(catalog)

    _gc(catalog, store=store)

    for path in old_files:
        assert not _exists(path)
        assert _exists(store.quarantine_path(path))
        store.restore(catalog.load_table(("raw_daily", "T")), path)
        assert _exists(path) and not _exists(store.quarantine_path(path))


def test_the_quarantine_is_emptied_only_after_its_days(catalog):
    tbl = _table(catalog)
    tbl.append(_rows(1))
    old_files = _data_files(tbl)
    _full_load(tbl, 2)
    store = _store(catalog)
    _gc(catalog, store=store)
    root = "file://" + store.file_root
    day = datetime(2026, 10, 2, tzinfo=timezone.utc)

    assert store.purge(tbl, root, 7, day + timedelta(days=6)) == (0, 0)
    assert all(_exists(store.quarantine_path(p)) for p in old_files)
    files, size = store.purge(tbl, root, 7, day + timedelta(days=8))
    assert files >= len(old_files) and size > 0
    assert not any(_exists(store.quarantine_path(p)) for p in old_files)


def test_a_moved_file_a_snapshot_still_needs_goes_straight_back(catalog, monkeypatch):
    """Whatever got the reachability wrong, the re-read metadata decides."""
    tbl = _table(catalog)
    tbl.append(_rows(1))
    first = _data_files(tbl)
    tbl.append(_rows(2))  # the second snapshot still reads the first file

    calls = {"n": 0}
    real_files = gc._Reach.files

    def sabotaged(self, snapshots):
        calls["n"] += 1
        return set() if calls["n"] == 2 else real_files(self, snapshots)

    monkeypatch.setattr(gc._Reach, "files", sabotaged)
    result = _gc(catalog)

    assert result.restored >= 1 and result.error
    assert all(_exists(p) for p in first)
    tbl = catalog.load_table(("raw_daily", "T"))
    assert sorted(tbl.scan().to_arrow().column("ID").to_pylist()) == [1, 2]


def test_nothing_is_deleted_without_a_quarantine(catalog):
    tbl = _table(catalog)
    tbl.append(_rows(1))
    _full_load(tbl, 2)
    with pytest.raises(ValueError):
        gc._discard_all(None, tbl, ["file:///x"], {}, False, [])
