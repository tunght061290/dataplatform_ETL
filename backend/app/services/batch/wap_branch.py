"""FINAL_BATCH Section 24 + 67 — WAP (write-audit-publish) branch client.

Wraps pyiceberg 0.11 branch-management API for the batch publish state
machine.  The full Section 67.3 sequence:

  1. acquire fenced table lock          → IcebergPublishLockService
  2. read + persist main head S0        → this module (`get_main_head`)
  3. create attempt branch at S0        → this module (`create_attempt_branch`)
  4. reset attempt branch (empty)       → this module (`reset_branch`)
  5. assert main == S0                  → this module (`get_main_head`)
  6. SeaTunnel writes APPEND_DATA → branch  → SeaTunnel's job (external)
  7. capture branch head S1              → this module (`get_branch_head`)
  8. verify (count, fingerprint, ...)    → verification_tier2 + row_fingerprint
  9. under valid fence, re-read main == S0
  10. fast-forward main → attempt branch  → this module (`fast_forward_main`)
  11. re-read main == S1                → this module (`get_main_head`)
  12. refresh StarRocks visibility      → out of scope (SR REFRESH TABLE)
  13. mark READY + release consumers
  14. retain rollback tag                → this module (`create_rollback_tag`)

Naming per Section 67.1:  `batch_r_<32 hex>_a_<attempt>`.  Never accept
a user-supplied branch name — the client normalises + validates.

Limitations of this cut:
- Actually WRITING to the attempt branch is SeaTunnel's job — the
  Iceberg sink must be configured to commit to `branch=<name>`.
  pyiceberg 0.11 doesn't expose branch-qualified DML directly, so
  this client cannot substitute for a working sink-side branch write.
- fast_forward here is implemented via `set_current_snapshot` on the
  main branch pointing at the attempt-branch head; verify your Iceberg
  engine treats this as equivalent to a proper fast_forward before
  enabling in production.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Optional


BRANCH_NAME_PATTERN = re.compile(r"^batch_r_[0-9a-f]{32}_a_\d+$")


class InvalidBranchName(ValueError):
    """Raised when a supplied branch name isn't the sanitised
    Section 67.1 form."""


class WAPStateError(RuntimeError):
    """Raised for state-machine violations — e.g. asked to fast-forward
    a branch that no longer exists, or main drifted mid-attempt."""


@dataclass(frozen=True)
class AttemptBranchIdentity:
    """The sanitised identity of one publish attempt.  Every state
    transition passes this dataclass so the branch name + run + attempt
    stay coupled and can't get out of sync in caller code."""
    run_id_hex: str  # 32 lowercase hex chars
    attempt: int
    branch_name: str  # `batch_r_<hex>_a_<n>`

    @classmethod
    def make(cls, run_id_hex: str, attempt: int) -> "AttemptBranchIdentity":
        if not re.fullmatch(r"[0-9a-fA-F]{32}", run_id_hex):
            raise InvalidBranchName(
                f"run_id_hex must be 32 hex chars; got {run_id_hex!r}"
            )
        if attempt < 1:
            raise InvalidBranchName(
                f"attempt must be >= 1; got {attempt}"
            )
        hex_lower = run_id_hex.lower()
        return cls(
            run_id_hex=hex_lower,
            attempt=attempt,
            branch_name=f"batch_r_{hex_lower}_a_{attempt}",
        )


def parse_branch_name(name: str) -> AttemptBranchIdentity:
    """Reverse — used by ops tooling to identify an orphan branch."""
    if not BRANCH_NAME_PATTERN.match(name):
        raise InvalidBranchName(
            f"branch name {name!r} does not match batch_r_<hex32>_a_<n>"
        )
    hex_part = name[len("batch_r_"):len("batch_r_") + 32]
    attempt_str = name[len("batch_r_") + 32 + len("_a_"):]
    return AttemptBranchIdentity(
        run_id_hex=hex_part,
        attempt=int(attempt_str),
        branch_name=name,
    )


class WAPBranchClient:
    """Thin wrapper around a pyiceberg Table object.  Keeps state-
    machine logic out of pipeline_run_service so the publish sequence
    can be unit-tested by injecting a FakeTable.

    Caller responsible for holding the fenced lock — this client does
    NOT acquire.  Every transition should be preceded by a
    IcebergPublishLockService.check() so a lost lease is caught before
    we mutate any branch state.
    """

    def __init__(self, table) -> None:
        # `table` is a pyiceberg.table.Table (or duck-typed FakeTable
        # in tests) — we don't tighten the type so the module doesn't
        # import pyiceberg at module scope (Dagster code-server cold-
        # start would pull it unconditionally).
        self._table = table

    def get_main_head(self) -> Optional[int]:
        """Snapshot ID at the tip of `main`.  None if the table has no
        snapshots yet (fresh table)."""
        snap = self._table.current_snapshot()
        return snap.snapshot_id if snap else None

    def get_branch_head(self, branch_name: str) -> Optional[int]:
        """Snapshot ID at the tip of a named branch.  None if branch
        doesn't exist.  Uses `snapshot_by_name` where available; falls
        back to reading table refs when the runtime doesn't expose the
        helper."""
        if not BRANCH_NAME_PATTERN.match(branch_name):
            raise InvalidBranchName(branch_name)
        try:
            snap = self._table.snapshot_by_name(branch_name)
        except AttributeError:
            snap = None
            refs = getattr(self._table, "refs", None)
            if callable(refs):
                refs_map = refs()
                ref = refs_map.get(branch_name) if isinstance(refs_map, dict) else None
                if ref is not None:
                    snap_id = getattr(ref, "snapshot_id", None)
                    return snap_id
        return snap.snapshot_id if snap else None

    def create_attempt_branch(
        self,
        *,
        identity: AttemptBranchIdentity,
        base_snapshot_id: Optional[int],
    ) -> None:
        """Create a new branch pointing at `base_snapshot_id` (or main
        head if None).  Raises if branch already exists — caller should
        `reset_branch` explicitly to signal intent to overwrite."""
        if self.get_branch_head(identity.branch_name) is not None:
            raise WAPStateError(
                f"branch {identity.branch_name!r} already exists — "
                "reset_branch first if intentional"
            )
        base = base_snapshot_id
        if base is None:
            base = self.get_main_head()
        if base is None:
            raise WAPStateError(
                "cannot create attempt branch on table with no snapshots"
            )
        self._table.manage_snapshots().create_branch(
            snapshot_id=base, branch_name=identity.branch_name,
        ).commit()

    def reset_branch(
        self,
        *,
        identity: AttemptBranchIdentity,
        base_snapshot_id: Optional[int],
    ) -> None:
        """Remove the branch if present, then recreate at
        `base_snapshot_id`.  Idempotent for re-runs of a failed attempt.
        """
        head = self.get_branch_head(identity.branch_name)
        if head is not None:
            self._table.manage_snapshots().remove_branch(
                branch_name=identity.branch_name,
            ).commit()
        base = base_snapshot_id if base_snapshot_id is not None else self.get_main_head()
        if base is None:
            raise WAPStateError(
                "cannot reset branch on table with no snapshots"
            )
        self._table.manage_snapshots().create_branch(
            snapshot_id=base, branch_name=identity.branch_name,
        ).commit()

    def fast_forward_main(
        self,
        *,
        identity: AttemptBranchIdentity,
        expected_base_main: int,
    ) -> int:
        """Advance `main` to the attempt branch's current head.  Fails
        if main has drifted from `expected_base_main` — someone else
        committed while we were writing.  Returns the new main head."""
        actual_base = self.get_main_head()
        if actual_base != expected_base_main:
            raise WAPStateError(
                f"main drifted: expected base={expected_base_main}, "
                f"actual={actual_base}"
            )
        branch_head = self.get_branch_head(identity.branch_name)
        if branch_head is None:
            raise WAPStateError(
                f"attempt branch {identity.branch_name!r} has no head — "
                "did the sink write anything?"
            )
        self._table.manage_snapshots().set_current_snapshot(
            snapshot_id=branch_head,
        ).commit()
        return branch_head

    def create_rollback_tag(
        self,
        *,
        tag_name: str,
        snapshot_id: int,
    ) -> None:
        """Freeze a snapshot ID as a named tag so a botched publish can
        be rolled back to the last known-good state within the
        retention window.  Tag name must be operator-supplied
        deliberately (unlike branch which is auto-derived)."""
        if not re.fullmatch(r"[A-Za-z0-9_.-]{1,200}", tag_name):
            raise InvalidBranchName(
                f"tag_name {tag_name!r} disallowed — use [A-Za-z0-9_.-]"
            )
        self._table.manage_snapshots().create_tag(
            snapshot_id=snapshot_id, tag_name=tag_name,
        ).commit()

    def remove_branch(self, branch_name: str) -> None:
        """Best-effort cleanup — no-op if branch already gone.  Called
        after successful fast_forward + verification, or on abort."""
        if not BRANCH_NAME_PATTERN.match(branch_name):
            raise InvalidBranchName(branch_name)
        if self.get_branch_head(branch_name) is None:
            return
        self._table.manage_snapshots().remove_branch(
            branch_name=branch_name,
        ).commit()
