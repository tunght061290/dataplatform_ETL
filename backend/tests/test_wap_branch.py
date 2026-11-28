"""Unit tests for FINAL_BATCH Section 67 WAP branch client.

Uses a FakeTable to drive the state-machine paths without needing a
real Iceberg REST catalog + MinIO round-trip.  Integration coverage
requires a live Lakekeeper + is left to E2E infra tests.
"""
from __future__ import annotations

import pytest

from app.services.batch.wap_branch import (
    AttemptBranchIdentity,
    InvalidBranchName,
    WAPBranchClient,
    WAPStateError,
    parse_branch_name,
)


# ── AttemptBranchIdentity — Section 67.1 sanitisation ────────────────


def test_identity_make_normalises_hex_to_lower():
    ident = AttemptBranchIdentity.make("A" * 32, 1)
    assert ident.run_id_hex == "a" * 32
    assert ident.branch_name == f"batch_r_{'a' * 32}_a_1"


def test_identity_rejects_non_hex_run_id():
    with pytest.raises(InvalidBranchName, match="hex"):
        AttemptBranchIdentity.make("not-hex", 1)


def test_identity_rejects_wrong_length_run_id():
    with pytest.raises(InvalidBranchName, match="hex"):
        AttemptBranchIdentity.make("abc", 1)


def test_identity_rejects_zero_or_negative_attempt():
    with pytest.raises(InvalidBranchName, match="attempt"):
        AttemptBranchIdentity.make("a" * 32, 0)
    with pytest.raises(InvalidBranchName, match="attempt"):
        AttemptBranchIdentity.make("a" * 32, -3)


def test_parse_branch_name_reverses_make():
    ident = AttemptBranchIdentity.make("f" * 32, 7)
    parsed = parse_branch_name(ident.branch_name)
    assert parsed == ident


def test_parse_branch_name_rejects_arbitrary_input():
    with pytest.raises(InvalidBranchName):
        parse_branch_name("main")
    with pytest.raises(InvalidBranchName):
        parse_branch_name("batch_r_short_a_1")


# ── FakeTable + client state machine ─────────────────────────────────


class FakeSnapshot:
    def __init__(self, snapshot_id: int):
        self.snapshot_id = snapshot_id


class FakeRef:
    def __init__(self, snapshot_id: int):
        self.snapshot_id = snapshot_id


class FakeManageSnapshots:
    def __init__(self, table: "FakeTable"):
        self._table = table
        self._ops: list = []

    def create_branch(self, *, snapshot_id: int, branch_name: str):
        self._ops.append(("create_branch", branch_name, snapshot_id))
        return self

    def remove_branch(self, *, branch_name: str):
        self._ops.append(("remove_branch", branch_name))
        return self

    def set_current_snapshot(self, *, snapshot_id: int):
        self._ops.append(("set_current_snapshot", snapshot_id))
        return self

    def create_tag(self, *, snapshot_id: int, tag_name: str):
        self._ops.append(("create_tag", tag_name, snapshot_id))
        return self

    def commit(self):
        for op in self._ops:
            self._apply(op)
        self._ops.clear()

    def _apply(self, op):
        kind = op[0]
        if kind == "create_branch":
            self._table._branches[op[1]] = op[2]
        elif kind == "remove_branch":
            self._table._branches.pop(op[1], None)
        elif kind == "set_current_snapshot":
            self._table._main_head = op[1]
        elif kind == "create_tag":
            self._table._tags[op[1]] = op[2]


class FakeTable:
    def __init__(self, initial_snapshot_id: int | None = 100):
        self._main_head: int | None = initial_snapshot_id
        self._branches: dict[str, int] = {}
        self._tags: dict[str, int] = {}

    def current_snapshot(self) -> FakeSnapshot | None:
        return FakeSnapshot(self._main_head) if self._main_head else None

    def snapshot_by_name(self, name: str):
        snap_id = self._branches.get(name)
        return FakeSnapshot(snap_id) if snap_id is not None else None

    def manage_snapshots(self) -> FakeManageSnapshots:
        return FakeManageSnapshots(self)


def _ident(attempt: int = 1) -> AttemptBranchIdentity:
    return AttemptBranchIdentity.make("a" * 32, attempt)


# ── get_main_head + get_branch_head ──────────────────────────────────


def test_get_main_head_returns_current_snapshot_id():
    client = WAPBranchClient(FakeTable(initial_snapshot_id=500))
    assert client.get_main_head() == 500


def test_get_main_head_returns_none_on_fresh_table():
    client = WAPBranchClient(FakeTable(initial_snapshot_id=None))
    assert client.get_main_head() is None


def test_get_branch_head_returns_none_when_branch_missing():
    client = WAPBranchClient(FakeTable())
    assert client.get_branch_head(_ident().branch_name) is None


def test_get_branch_head_rejects_bad_name():
    client = WAPBranchClient(FakeTable())
    with pytest.raises(InvalidBranchName):
        client.get_branch_head("not-a-branch")


# ── create_attempt_branch ────────────────────────────────────────────


def test_create_attempt_branch_uses_main_head_by_default():
    table = FakeTable(initial_snapshot_id=42)
    client = WAPBranchClient(table)
    client.create_attempt_branch(identity=_ident(), base_snapshot_id=None)
    assert table._branches[_ident().branch_name] == 42


def test_create_attempt_branch_respects_explicit_base():
    table = FakeTable(initial_snapshot_id=100)
    client = WAPBranchClient(table)
    client.create_attempt_branch(identity=_ident(), base_snapshot_id=50)
    assert table._branches[_ident().branch_name] == 50


def test_create_attempt_branch_refuses_existing():
    table = FakeTable(initial_snapshot_id=100)
    table._branches[_ident().branch_name] = 999  # pre-existing
    client = WAPBranchClient(table)
    with pytest.raises(WAPStateError, match="already exists"):
        client.create_attempt_branch(identity=_ident(), base_snapshot_id=None)


def test_create_attempt_branch_refuses_when_no_main_head():
    """Fresh table with no snapshots cannot have an attempt branch —
    Section 67.3 step 2 requires reading main head first."""
    table = FakeTable(initial_snapshot_id=None)
    client = WAPBranchClient(table)
    with pytest.raises(WAPStateError, match="no snapshots"):
        client.create_attempt_branch(identity=_ident(), base_snapshot_id=None)


# ── reset_branch (idempotent for retries) ────────────────────────────


def test_reset_branch_creates_if_absent():
    table = FakeTable(initial_snapshot_id=100)
    client = WAPBranchClient(table)
    client.reset_branch(identity=_ident(), base_snapshot_id=None)
    assert table._branches[_ident().branch_name] == 100


def test_reset_branch_removes_then_recreates_if_present():
    table = FakeTable(initial_snapshot_id=100)
    table._branches[_ident().branch_name] = 999
    client = WAPBranchClient(table)
    client.reset_branch(identity=_ident(), base_snapshot_id=None)
    # Now points at main head, not the stale 999
    assert table._branches[_ident().branch_name] == 100


# ── fast_forward_main (Section 67.3 step 10) ─────────────────────────


def test_fast_forward_main_advances_when_base_matches():
    table = FakeTable(initial_snapshot_id=100)
    client = WAPBranchClient(table)
    client.create_attempt_branch(identity=_ident(), base_snapshot_id=None)
    # Simulate SeaTunnel writing new snapshot to the branch.
    table._branches[_ident().branch_name] = 250
    new_head = client.fast_forward_main(
        identity=_ident(), expected_base_main=100,
    )
    assert new_head == 250
    assert table._main_head == 250


def test_fast_forward_main_refuses_when_main_drifted():
    """Section 67.3 step 9 gate — main must equal S0 before fast-forward."""
    table = FakeTable(initial_snapshot_id=100)
    client = WAPBranchClient(table)
    client.create_attempt_branch(identity=_ident(), base_snapshot_id=None)
    table._branches[_ident().branch_name] = 250
    table._main_head = 175  # someone else committed
    with pytest.raises(WAPStateError, match="drifted"):
        client.fast_forward_main(
            identity=_ident(), expected_base_main=100,
        )


def test_fast_forward_refuses_when_branch_empty():
    """If the sink never wrote to the branch, branch head == base
    still, but we detect via missing branch entirely."""
    table = FakeTable(initial_snapshot_id=100)
    client = WAPBranchClient(table)
    with pytest.raises(WAPStateError, match="no head"):
        client.fast_forward_main(
            identity=_ident(), expected_base_main=100,
        )


# ── Rollback tag ─────────────────────────────────────────────────────


def test_create_rollback_tag_stores_snapshot_ref():
    table = FakeTable(initial_snapshot_id=100)
    client = WAPBranchClient(table)
    client.create_rollback_tag(tag_name="pre_2026_08_17", snapshot_id=100)
    assert table._tags["pre_2026_08_17"] == 100


def test_create_rollback_tag_rejects_bad_name():
    client = WAPBranchClient(FakeTable())
    with pytest.raises(InvalidBranchName):
        client.create_rollback_tag(tag_name="bad name!@#", snapshot_id=1)


# ── remove_branch cleanup ────────────────────────────────────────────


def test_remove_branch_deletes_when_present():
    table = FakeTable(initial_snapshot_id=100)
    table._branches[_ident().branch_name] = 200
    client = WAPBranchClient(table)
    client.remove_branch(_ident().branch_name)
    assert _ident().branch_name not in table._branches


def test_remove_branch_noop_when_absent():
    table = FakeTable(initial_snapshot_id=100)
    client = WAPBranchClient(table)
    # No exception, no state change.
    client.remove_branch(_ident().branch_name)


def test_remove_branch_rejects_bad_name():
    client = WAPBranchClient(FakeTable())
    with pytest.raises(InvalidBranchName):
        client.remove_branch("main")


# ── End-to-end WAP sequence (steps 2-14 minus SeaTunnel write) ──────


def test_full_wap_sequence_walkthrough():
    """Simulate Section 67.3 minus SeaTunnel's own write step."""
    table = FakeTable(initial_snapshot_id=1000)
    client = WAPBranchClient(table)
    ident = _ident(attempt=1)

    # Step 2 — read main
    s0 = client.get_main_head()
    assert s0 == 1000

    # Step 3-4 — create + reset attempt branch
    client.create_attempt_branch(identity=ident, base_snapshot_id=s0)
    client.reset_branch(identity=ident, base_snapshot_id=s0)  # idempotent

    # Step 5 — assert main still S0
    assert client.get_main_head() == s0

    # Step 6 — SeaTunnel writes; simulate branch snapshot advance.
    table._branches[ident.branch_name] = 2000

    # Step 7 — capture branch head
    s1 = client.get_branch_head(ident.branch_name)
    assert s1 == 2000

    # Step 9-10 — assert main unchanged + fast-forward
    new_main = client.fast_forward_main(
        identity=ident, expected_base_main=s0,
    )
    assert new_main == s1

    # Step 11 — main now equals S1
    assert client.get_main_head() == s1

    # Step 14 — retain rollback tag pointing at S0.
    client.create_rollback_tag(tag_name="pre_run_1", snapshot_id=s0)
    assert table._tags["pre_run_1"] == s0

    # Cleanup — remove attempt branch after publish + verification pass
    client.remove_branch(ident.branch_name)
    assert ident.branch_name not in table._branches
