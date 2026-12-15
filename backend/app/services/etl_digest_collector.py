"""Read the ETL digest's evidence from the control plane only.

The inventory and schedule revisions are read independently of run history.
In particular, this does not use the freshness repair sensor's candidate list:
that list intentionally excludes pipelines that have never worked. No source
connection, business table COUNT or worker action is performed here.
"""
from __future__ import annotations

import json
import re
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Mapping
from zoneinfo import ZoneInfo


def _record(value: Any) -> dict[str, Any]:
    if isinstance(value, Mapping):
        return dict(value)
    return {a.key: getattr(value, a.key) for a in value.__mapper__.column_attrs}


def _json(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
            return parsed if isinstance(parsed, dict) else {}
        except (TypeError, ValueError):
            pass
    return {}


def _time(value: Any) -> datetime | None:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    if not isinstance(value, datetime):
        return None
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value


def _base(value: Any) -> str:
    return re.sub(r"(?:_v\d+|__rr_[a-zA-Z0-9]+)$", "", str(value or ""), flags=re.I).upper()


def _entry(value: Any, table: str) -> dict[str, Any]:
    return next((v for k, v in _json(value).items() if _base(k) == table and isinstance(v, dict)), {})


def _verdict(value: Any) -> str:
    status = str(value or "").upper()
    if status in {"MATCH", "PASS", "PASSED", "SUCCESS"}:
        return "passed"
    if status == "ERROR":
        return "error"
    if status in {"UNMATCH", "MISMATCH", "FAIL", "FAILED"}:
        return "failed"
    if status in {"PENDING", "RUNNING", "NOT_STARTED", "NOT_COMPLETED", "NOT_CHECKED"}:
        return "pending"
    return "unknown"


def _table_identity(row: dict[str, Any]) -> tuple[str, str, str]:
    return tuple(str(row.get(k) or "").casefold() for k in ("source_schema", "source_table", "sink_table"))


def _automatic_retry_slice(run: dict[str, Any], all_runs: dict[str, dict[str, Any]]) -> bool:
    """An auto retry's saved source slice is not a standalone backfill.

    The retry sensor passes ``backfill_tables`` to preserve what the parent
    was asked to load. Only a complete automatic lineage to a scheduled root
    can establish this; a manual ancestor or missing parent stays excluded.
    """
    if run.get("triggered_by") != "auto_retry" or not run.get("parent_run_id"):
        return False
    seen = {str(run["id"])}
    current = run
    for _ in range(64):
        parent_id = str(current.get("parent_run_id") or "")
        if not parent_id:
            meta = _json(current.get("run_metadata", current.get("metadata")))
            request = _json(meta.get("trigger_request"))
            return (current.get("triggered_by") in {"schedule", "event", "reconcile"}
                    and not (request.get("backfill_from") or request.get("backfill_tables")
                             or meta.get("scope") == "backfill" or meta.get("run_scope") == "backfill"))
        if parent_id in seen:
            return False
        seen.add(parent_id)
        parent = all_runs.get(parent_id)
        if parent is None or str(parent.get("pipeline_id")) != str(run["pipeline_id"]):
            return False
        if parent.get("triggered_by") not in {"schedule", "event", "reconcile", "auto_retry"}:
            return False
        current = parent
    return False


def _manual_retry_slice(run: dict[str, Any], all_runs: dict[str, dict[str, Any]],
                        tables: Mapping[str, dict[str, Any]], pipe: dict[str, Any], tz: ZoneInfo) -> bool:
    """An operator's re-run of a failed scheduled run that reloads exactly its slice.

    Catch-up runs after a sink incident name, per table, the range the failed
    run was asked to load. An operator could ask for any range, so each one
    must be the slice the table's own watermark gives for the scheduled root's
    day; anything else is a history reload.
    """
    if run.get("triggered_by") != "manual" or not run.get("parent_run_id"):
        return False
    request = _json(_json(run.get("run_metadata", run.get("metadata"))).get("trigger_request"))
    entries = request.get("backfill_tables")
    if request.get("backfill_from") or not isinstance(entries, list) or not entries:
        return False
    seen = {str(run["id"])}
    current = run
    for _ in range(64):
        parent_id = str(current.get("parent_run_id") or "")
        if not parent_id:
            break
        if parent_id in seen:
            return False
        seen.add(parent_id)
        current = all_runs.get(parent_id)
        if current is None or str(current.get("pipeline_id")) != str(run["pipeline_id"]):
            return False
        if current.get("triggered_by") not in {"schedule", "event", "reconcile", "auto_retry", "manual"}:
            return False
    else:
        return False
    meta = _json(current.get("run_metadata", current.get("metadata")))
    root_request = _json(meta.get("trigger_request"))
    if (current.get("triggered_by") not in {"schedule", "event", "reconcile"}
            or root_request.get("backfill_from") or root_request.get("backfill_tables")
            or meta.get("scope") == "backfill" or meta.get("run_scope") == "backfill"):
        return False
    occurrence = _time(meta.get("scheduled_occurrence") or _json(meta.get("scheduled_readiness")).get("occurrence"))
    if occurrence is None:
        return False
    from types import SimpleNamespace

    from app.modules.pipeline.readiness_template import window_of_table

    day = occurrence.astimezone(tz).date()
    for entry in entries:
        table = tables.get(str((entry or {}).get("table_id"))) if isinstance(entry, dict) else None
        if table is None or str(table.get("pipeline_id")) != str(run["pipeline_id"]):
            return False
        try:
            window = window_of_table(SimpleNamespace(
                sync_mode=table.get("sync_mode") or pipe.get("sync_mode"),
                watermark_initial=table.get("watermark_initial"),
                watermark_value_kind=table.get("watermark_value_kind")), run_date=day)
        except Exception:  # noqa: BLE001 — a slice that cannot be worked out proves nothing
            return False
        if window is None or (str(entry.get("backfill_from")), str(entry.get("backfill_to"))) != tuple(map(str, window)):
            return False
    return True


def _config(pipe: dict[str, Any], tables: list[dict[str, Any]]) -> dict[str, Any]:
    snapshot = _json(pipe.get("snapshot_config"))
    direct = snapshot.get("kind") in {"snapshot_ssh", "hrm_snapshot"} and snapshot.get("operating_mode", "direct") == "direct"
    checks = list(pipe.get("required_checks") or [])
    if direct:
        checks.extend(["reconciliation", "snapshot_complete"])
    elif pipe.get("reconciliation_enabled"):
        checks.append("reconciliation")
    output = {
        "id": str(pipe["id"]), "name": pipe.get("name", str(pipe["id"])),
        "status": pipe.get("status", "active"),
        "schedule_type": pipe.get("schedule_type", "manual"),
        "cron_expression": pipe.get("cron_expression"),
        "depends_on_pipeline_id": str(pipe["depends_on_pipeline_id"]) if pipe.get("depends_on_pipeline_id") else None,
        "pipeline_type": pipe.get("pipeline_type", "batch"),
        "created_at": pipe.get("created_at"),
        "next_run_at": pipe.get("next_run_at"),
        "required_checks": sorted(set(checks)),
        "table_ids": [str(t["id"]) for t in tables] if tables and not direct else ["__pipeline__"],
        "table_created_at": {str(t["id"]): t.get("created_at") for t in tables},
        "tables": [{k: t.get(k) for k in ("id", "source_schema", "source_table", "sink_table", "ordinal", "created_at")} for t in tables],
    }
    if direct:
        output["snapshot_windows"] = snapshot.get("expected_windows") or ["1200", "2300"]
        raw_delay = snapshot.get("schedule_delay_minutes") or 0
        try:
            delay = int(raw_delay)
            if delay < 0 or isinstance(raw_delay, bool) or (isinstance(raw_delay, float) and raw_delay != delay):
                raise ValueError("Snapshot schedule delay must be a nonnegative integer")
        except (TypeError, ValueError, OverflowError):
            delay = 0
            output.setdefault("evidence_errors", []).append("invalid_snapshot_schedule_delay")
        output["snapshot_delay_minutes"] = delay
    if pipe.get("deadline_minutes") is not None:
        output["deadline_minutes"] = pipe["deadline_minutes"]
    if pipe.get("scope") is not None:
        output["scope"] = pipe["scope"]
    if pipe.get("occurrences") is not None:
        output["occurrences"] = pipe["occurrences"]
    return output


def _published(table: dict[str, Any], run: dict[str, Any], meta: dict[str, Any], intents: list[dict[str, Any]]) -> bool | None:
    name = _base(table.get("sink_table"))
    if not name:
        return None
    matching = [i for i in intents if str(i.get("run_id")) == str(run["id"]) and _base(i.get("base_table")) == name and _json(i.get("detail")).get("kind") != "retype"]
    intent = max(matching, key=lambda i: _time(i.get("created_at")) or datetime.min.replace(tzinfo=timezone.utc), default=None)
    promotions = [p for p in meta.get("schema_promotions", []) if isinstance(p, dict) and (_base(p.get("base_table")) == name or (p.get("pipeline_table_id") and str(p["pipeline_table_id"]) == str(table.get("pipeline_table_id"))))]
    atomic = name in {_base(t) for t in meta.get("atomic_publish_targets", [])}
    if intent is not None or atomic:
        # An open/abandoned newer intent cannot be overridden by an older
        # promotion record that happens to have the same base-table name.
        if intent is not None:
            return intent.get("phase") == "resolved"
        return bool(promotions)
    if promotions:
        return True
    staged_names = _json(_json(meta.get("range_replace")).get("staged"))
    staged = name in {_base(t) for t in staged_names}
    for key, value in meta.items():
        if key.startswith("range_replace_result"):
            result = _entry(_json(value).get("published"), name)
            if result:
                return bool(result.get("committed_at"))
    if staged:
        return False
    # Metadata says this is an unpublished build revision. A transport
    # success is insufficient even if its publish intent was never created.
    if table.get("sync_mode") == "full_load" and int(table.get("sink_version") or 1) > 1:
        return False
    # For writes in place, terminal table success is the publish evidence.
    status = str(table.get("status") or "").lower()
    return True if status == "success" else (False if status in {"failed", "canceled", "cancelled"} else None)


_READINESS_TIMEOUT = re.compile(r"^\s*Readiness timeout\b.*?check\s+([0-9a-f-]{36})", re.I | re.S)


def _source_wait(run: dict[str, Any], meta: dict[str, Any], checks: dict[str, dict[str, Any]]) -> dict[str, Any] | None:
    """The start condition a run gave up on, when its source was not ready."""
    error = str(run.get("error_message") or "")
    match = _READINESS_TIMEOUT.match(error)
    if match is None:
        return None
    check_id = str(_json(meta.get("readiness")).get("failed_check_id") or match.group(1))
    check = checks.get(check_id, {})
    return {"check": check.get("name"), "source": check.get("source"), "expired": True}


def _snapshot_occurrence(meta: dict[str, Any], run: dict[str, Any], tz: ZoneInfo) -> datetime | None:
    key = str(meta.get("snapshot_key") or meta.get("requested_snapshot") or "")
    window = str(meta.get("window") or "").replace(":", "")
    if not re.fullmatch(r"\d{4}", window):
        # The source folder's hour identifies the delivery window, but its
        # minute is not necessarily the scheduler minute.
        return None
    if re.match(r"^\d{8}_", key):
        day = key[:8]
    else:
        created = _time(run.get("created_at"))
        if created is None:
            return None
        day = created.astimezone(tz).strftime("%Y%m%d")
    try:
        return datetime.strptime(day + window, "%Y%m%d%H%M").replace(tzinfo=tz)
    except ValueError:
        return None


def _legacy_scheduled_occurrence(pipe: dict[str, Any], run: dict[str, Any], meta: dict[str, Any], tz: ZoneInfo) -> tuple[datetime | None, str | None]:
    """Account for the old scheduler's next-occurrence run-key bug.

    Legacy keys sometimes contain the *next* scheduled instant, after the
    watermark was advanced. They are usable only with a matching historical
    schedule, business date and dispatch within 60 seconds of the prior slot.
    Manual work and delayed/ambiguous automatic work never get this fallback.
    """
    if run.get("triggered_by") != "schedule" or run.get("parent_run_id"):
        return None, None
    raw = str(meta.get("scheduler_run_key") or "")
    prefixes = (f"pipeline-cron-{pipe['id']}-", f"pipeline-cron-tables-{pipe['id']}-")
    prefix = next((p for p in prefixes if raw.startswith(p)), None)
    created = _time(run.get("created_at"))
    if prefix is None or created is None or not meta.get("run_date"):
        return None, None
    timestamp = re.match(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:\d\d)", raw[len(prefix):])
    if timestamp is None:
        return None, None
    tagged = _time(timestamp.group())
    # Revisions supplied here have already been ordered by timestamp/version
    # and normalized to digest-facing configuration.
    config = pipe
    for revision in pipe.get("revisions") or []:
        effective = _time(revision.get("effective_at") or revision.get("created_at"))
        if effective is not None and effective <= created:
            config = {**pipe, **revision.get("config", {})}
    expression = config.get("cron_expression")
    if config.get("schedule_type") != "cron" or not expression:
        return None, None
    from croniter import croniter
    try:
        candidate = croniter(expression, created.astimezone(tz) + timedelta(microseconds=1)).get_prev(datetime)
        following = croniter(expression, candidate).get_next(datetime)
    except (ValueError, KeyError, OverflowError):
        return None, None
    if not (0 <= (created - candidate).total_seconds() <= 60):
        return None, None
    if str(meta["run_date"]) != candidate.astimezone(tz).date().isoformat():
        return None, None
    if tagged == candidate:
        return candidate, "scheduler_run_key"
    if tagged == following:
        return candidate, "legacy_next_cron_key"
    return None, None


def _snapshot_result(run: dict[str, Any], meta: dict[str, Any], snapshot: dict[str, Any] | None, files: list[dict[str, Any]]) -> dict[str, Any]:
    status = str(run.get("status") or "unknown").lower()
    evidence = meta
    selected = meta.get("run_scope") == "selected_files"
    manifest_complete = False
    if snapshot is not None:
        registry_meta = _json(snapshot.get("snapshot_metadata"))
        last_retry = _json(registry_meta.get("last_retry"))
        registry_run_id = last_retry.get("run_id") or registry_meta.get("run_id")
        expected = snapshot.get("table_count")
        # Current manifest state proves the latest run's recovery. Applying
        # it to every older failed attempt would erase recovery history.
        manifest_complete = str(registry_run_id or "") == str(run["id"]) and isinstance(expected, int) and expected > 0 and len({f.get("source_table") for f in files}) == expected and all(f.get("state") == "reconciled" for f in files)
        if manifest_complete and snapshot.get("state") == "gold_success":
            evidence = {**meta, **registry_meta, **last_retry}
            # The registry merges retried files into the same manifest.
            status = "success"
    items = [i for i in evidence.get("table_reconciliation", []) if isinstance(i, dict)]
    expected_count = snapshot.get("table_count") if snapshot is not None else run.get("total_tables")
    all_files = not selected
    complete = manifest_complete or (all_files and isinstance(expected_count, int) and expected_count > 0 and len({i.get("table") for i in items if i.get("table")}) == expected_count)
    count_verdict = _verdict(evidence.get("reconciliation_status"))
    if manifest_complete and snapshot is not None and snapshot.get("state") == "gold_success":
        # A selected-file retry preserves the original snapshot metadata;
        # the merged registry counts, rather than the old MISMATCH string,
        # describe whether every file is now reconciled.
        source, target = snapshot.get("source_row_count"), snapshot.get("target_row_count")
        if source is not None and target is not None:
            # DQ flags describe source content. Their configured quality
            # policy is separate from source-versus-current row-count parity.
            count_verdict = "passed" if source == target and snapshot.get("diff_count") == 0 else "failed"
            items = []
    if any(i.get("matched") is False for i in items):
        count_verdict = "failed"
    elif count_verdict == "passed" and not (complete and ((items and all(i.get("matched") is True for i in items)) or manifest_complete)):
        count_verdict = "unknown"
    return {
        "table_id": "__pipeline__", "status": status,
        "published": status == "success" and complete,
        "checks": {
            "snapshot_complete": "passed" if complete else "unknown",
            "reconciliation": count_verdict,
        },
    }


def _notification_advisories(notifications: Iterable[Any]) -> list[dict[str, Any]]:
    """One source event, irrespective of how many recipients got inbox rows.

    Project only catalog diff fields; notification bodies, user IDs and
    delivery/channel configuration never enter the digest snapshot.
    """
    output = []
    seen = set()
    for raw in notifications:
        row = _record(raw)
        if row.get("event_type") != "SCHEMA_CHANGE":
            continue
        meta = _json(row.get("event_metadata"))
        kind = meta.get("kind")
        if kind not in {"new_tables_detected", "schema_columns_changed"}:
            # Batch schema changes are read from their own history.
            continue
        resource = str(meta.get("connection_id") or row.get("resource_id") or "")
        diff = {key: meta.get(key) for key in ("new_tables", "changes", "totals", "count", "truncated") if key in meta}
        event_id = str(meta.get("crawl_run_id") or meta.get("run_id") or "")
        # The dedicated advisory ledger preserves first-seen changes when
        # there were no personal recipients. Its crawl ID can differ from a
        # later inbox copy of exactly the same source diff.
        key = (kind, resource, json.dumps(diff, sort_keys=True, default=str))
        if key in seen:
            continue
        seen.add(key)
        totals = _json(meta.get("totals"))
        def count(value: Any) -> int:
            return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else 0
        tables = meta.get("new_tables") if isinstance(meta.get("new_tables"), list) else []
        output.append({
            "kind": kind, "connection_id": resource,
            "connection_name": meta.get("connection_name") or row.get("resource_name"),
            "detected_at": row.get("created_at"), "event_id": event_id,
            "severity": row.get("severity"),
            "new_tables": count(meta.get("count")) if kind == "new_tables_detected" else 0,
            "added_columns": count(totals.get("added")),
            "removed_columns": count(totals.get("removed")),
            "modified_columns": count(totals.get("modified")),
            "sample_tables": [{k: t.get(k) for k in ("schema", "table", "object_type")} for t in tables[:5] if isinstance(t, dict)],
            "truncated": count(meta.get("truncated")),
        })
    return output


def normalize_digest_snapshot(
    pipelines: Iterable[Any], tables: Iterable[Any], runs: Iterable[Any], table_runs: Iterable[Any], *,
    window_start: datetime, window_end: datetime, now: datetime | None = None,
    revisions: Iterable[Any] = (), publish_intents: Iterable[Any] = (),
    snapshot_instances: Iterable[Any] = (), snapshot_files: Iterable[Any] = (),
    schema_drifts: Iterable[Any] = (), notifications: Iterable[Any] = (),
    readiness_checks: Iterable[Any] = (),
    timezone_name: str = "Asia/Ho_Chi_Minh",
) -> dict[str, Any]:
    """Normalize ORM rows/dicts for ``etl_digest.build_digest``.

    Missing publication/check evidence remains unknown. The caller must not
    turn collection exceptions into an empty successful snapshot.
    """
    now = _time(now) or datetime.now(timezone.utc)
    tz = ZoneInfo(timezone_name)
    pipes = [_record(p) for p in pipelines]
    table_rows = [_record(t) for t in tables]
    raw_runs = [_record(r) for r in runs]
    children: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_pipeline: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_revision: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for table in table_rows:
        by_pipeline[str(table["pipeline_id"])].append(table)
    for row in table_runs:
        tr = _record(row)
        children[str(tr["run_id"])].append(tr)
    for row in revisions:
        revision = _record(row)
        by_revision[str(revision["pipeline_id"])].append(revision)
    intents = [_record(i) for i in publish_intents]
    snapshots = [_record(s) for s in snapshot_instances]
    files_by_snapshot: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in snapshot_files:
        file = _record(row)
        files_by_snapshot[str(file["snapshot_id"])].append(file)

    # Start conditions name the source a waiting job is waiting for.
    checks_by_pipeline: dict[str, list[dict[str, Any]]] = defaultdict(list)
    check_by_id: dict[str, dict[str, Any]] = {}
    for row in readiness_checks:
        check = _record(row)
        entry = {"id": str(check.get("id")), "name": check.get("name"),
                 "source": check.get("connection_name"),
                 "table_id": str(check["pipeline_table_id"]) if check.get("pipeline_table_id") else None}
        check_by_id[entry["id"]] = entry
        if check.get("enabled", True):
            checks_by_pipeline[str(check.get("pipeline_id"))].append(entry)

    output_pipes = []
    pipe_by_id = {str(p["id"]): p for p in pipes}
    for pipe in pipes:
        table_list = sorted(by_pipeline[str(pipe["id"])], key=lambda t: t.get("ordinal") or 0)
        normalized = _config(pipe, table_list)
        normalized["start_conditions"] = checks_by_pipeline.get(str(pipe["id"]), [])
        # What the scheduler reads to leave a start-condition table to another
        # occurrence of its slice (`etl_daily_jobs._cycle_settled`).
        conditions = normalized["start_conditions"]
        gated_whole = any(c["table_id"] is None for c in conditions)
        gated_own = {c["table_id"] for c in conditions if c["table_id"]}
        cycle_tables = {
            str(t["id"]): {"sync_mode": t.get("sync_mode") or pipe.get("sync_mode"),
                           "watermark_initial": t.get("watermark_initial"),
                           "watermark_value_kind": t.get("watermark_value_kind")}
            for t in table_list
            if gated_whole or str(t["id"]) in gated_own
        }
        if cycle_tables and normalized["table_ids"] != ["__pipeline__"]:
            normalized["cycle_tables"] = cycle_tables
        normalized["revisions"] = []
        ordered_revisions = sorted(by_revision[str(pipe["id"])], key=lambda r: (
            _time(r.get("created_at")) or datetime.min.replace(tzinfo=timezone.utc), int(r.get("version") or 0),
        ))
        for index, revision in enumerate(ordered_revisions):
            config = _json(revision.get("config"))
            historical_tables = []
            for entry in config.get("tables") or []:
                if not isinstance(entry, dict):
                    continue
                current = next((t for t in table_list if _table_identity(t) == _table_identity(entry)), None)
                tid = str(entry.get("id") or (current or {}).get("id") or "table:" + ".".join(_table_identity(entry)))
                historical_tables.append({**entry, "id": tid})
            historical = _config({**pipe, **config, "id": pipe["id"]}, historical_tables)
            # Early revision writers omitted status. Currently active rows
            # can retain their historical cron obligations conservatively;
            # an inactive row must not silently remove all prior promises.
            if "status" not in config and pipe.get("status") == "inactive":
                historical["status"] = "active"
                historical["evidence_errors"] = ["historical_activation_status_unknown"]
            historical.pop("created_at", None)
            effective = revision.get("created_at")
            if index == 0 and pipe.get("created_at"):
                # record_revision writes the pre-edit and post-edit versions
                # in one transaction. The first recorded pre-edit version is
                # the available baseline, not a configuration born that day.
                effective = pipe["created_at"]
            normalized["revisions"].append({"created_at": revision.get("created_at"), "effective_at": effective,
                                             "version": revision.get("version"), "config": historical})
        if ordered_revisions and pipe.get("status") == "inactive" and pipe.get("updated_at"):
            # A status-only save does not bump pipeline.version, so there is
            # no new revision row. The row's update time is the conservative
            # boundary after which the current inactive state is known.
            normalized["revisions"].append({"created_at": pipe["updated_at"], "effective_at": pipe["updated_at"],
                                             "version": int(pipe.get("version") or 0) + 1,
                                             "config": _config(pipe, table_list)})
        normalized["revisions"].sort(key=lambda r: (
            _time(r.get("effective_at") or r.get("created_at")) or datetime.min.replace(tzinfo=timezone.utc), int(r.get("version") or 0),
        ))
        output_pipes.append(normalized)

    output_runs = []
    normalized_by_id = {p["id"]: p for p in output_pipes}
    raw_run_by_id = {str(r["id"]): r for r in raw_runs}
    current_tables = {str(t["id"]): t for t in table_rows}
    for run in raw_runs:
        pipe = pipe_by_id.get(str(run["pipeline_id"]))
        if pipe is None:
            continue
        meta = _json(run.get("run_metadata", run.get("metadata")))
        readiness = _json(meta.get("scheduled_readiness"))
        output = {k: run.get(k) for k in ("status", "triggered_by", "run_number", "created_at", "started_at", "finished_at", "error_message")}
        output.update({"id": str(run["id"]), "pipeline_id": str(run["pipeline_id"]), "parent_run_id": str(run["parent_run_id"]) if run.get("parent_run_id") else None,
                       "scheduled_occurrence": meta.get("scheduled_occurrence") or readiness.get("occurrence"),
                       "run_date": meta.get("run_date"),
                       "run_scope": meta.get("run_scope"),
                       "is_retry": bool(run.get("is_retry") or run.get("parent_run_id")),
                       "retry_of_table_ordinals": run.get("retry_of_table_ordinals"),
                       "table_results": []})
        if not output["scheduled_occurrence"]:
            inferred, provenance = _legacy_scheduled_occurrence(normalized_by_id[str(pipe["id"])], run, meta, tz)
            if inferred is not None:
                output["scheduled_occurrence"] = inferred
                output["identity_source"] = provenance
            elif run.get("triggered_by") == "schedule" and not run.get("parent_run_id"):
                output["identity_unverified"] = True
        # An explicit historical backfill must not satisfy a normal scheduled
        # obligation just because it finished during the reporting window.
        request = _json(meta.get("trigger_request"))
        output["trigger_reason"] = request.get("reason") or meta.get("trigger_reason")
        output["is_backfill"] = bool(request.get("backfill_from") or request.get("backfill_tables")
                                     or str(run.get("triggered_by") or "").lower() == "backfill"
                                     or meta.get("scope") == "backfill" or meta.get("run_scope") == "backfill")
        output["backfill_is_retry_slice"] = bool(request.get("backfill_tables") and not request.get("backfill_from")
                                                 and meta.get("scope") != "backfill" and meta.get("run_scope") != "backfill"
                                                 and (_automatic_retry_slice(run, raw_run_by_id)
                                                      or _manual_retry_slice(run, raw_run_by_id, current_tables, pipe, tz)))
        if output["is_backfill"] and not output["backfill_is_retry_slice"]:
            output["scope"] = "backfill"
        if meta.get("scope") is not None:
            output["scope"] = meta["scope"]
        assigned = readiness.get("table_ids")
        if isinstance(assigned, list):
            output["table_ids"] = [str(t) for t in assigned]
        ordinals = run.get("retry_of_table_ordinals")
        if ordinals is None:
            ordinals = request.get("table_ordinals")
        if isinstance(ordinals, list) and "table_ids" not in output:
            config_tables = _json(meta.get("config_snapshot")).get("tables") or []
            if not config_tables and run.get("parent_run_id"):
                parent = raw_run_by_id.get(str(run["parent_run_id"]), {})
                parent_meta = _json(parent.get("run_metadata", parent.get("metadata")))
                config_tables = _json(parent_meta.get("config_snapshot")).get("tables") or []
            lookup_tables = config_tables or by_pipeline[str(pipe["id"])]
            output["table_ids"] = [str(t["id"]) for t in lookup_tables if isinstance(t, dict) and t.get("id") and t.get("ordinal") in ordinals]
        snapshot_config = _json(pipe.get("snapshot_config"))
        if snapshot_config.get("kind") in {"snapshot_ssh", "hrm_snapshot"}:
            candidates = [s for s in snapshots if str(s["pipeline_id"]) == str(pipe["id"]) and s.get("snapshot_key") == (meta.get("snapshot_key") or meta.get("requested_snapshot"))]
            snapshot = max(candidates, key=lambda s: _time(s.get("updated_at")) or now, default=None)
            # Window is retained in the registry even after the waiting run
            # crossed midnight, unlike the run's wall-clock creation date.
            window_meta = {**meta}
            if snapshot and not window_meta.get("window"):
                window_meta["window"] = snapshot.get("window")
            if not output["scheduled_occurrence"]:
                output["scheduled_occurrence"] = _snapshot_occurrence(window_meta, run, tz)
                if output["scheduled_occurrence"] is not None:
                    output.pop("identity_unverified", None)
                    output["identity_source"] = "snapshot_window"
            output["table_results"] = [_snapshot_result(run, meta, snapshot, files_by_snapshot[str(snapshot["id"])] if snapshot else [])]
            # Registry file merge can complete a previous partial snapshot.
            if output["table_results"][0]["status"] == "success":
                output["status"] = "success"
        else:
            expected = by_pipeline[str(pipe["id"])]
            own_tables = children[str(run["id"])]
            if not expected and not own_tables:
                own_tables = [{**run, "pipeline_table_id": "__pipeline__", "sink_table": pipe.get("sink_table"), "sync_mode": pipe.get("sync_mode")}]
            verification = _json(meta.get("verification"))
            successful = [t for t in own_tables if t.get("status") == "success"]
            # A pipeline-level verdict is scoped to published tables, so a
            # one-table check can never verify an entire multi-table run.
            count = verification.get("checks")
            coverage = type(count) is int and count >= len(successful) and count > 0
            # PARTIAL_MATCH describes a partially delivered run whose
            # published tables all passed reconciliation. Those tables keep
            # their evidence when the failed sibling is repaired separately.
            # It is not a verdict for the failed/unpublished tables.
            partial_published_match = (
                coverage
                and str(verification.get("status") or "").upper() == "PARTIAL_MATCH"
                and verification.get("scope") == "published_tables"
                and all(type(verification.get(key)) is int for key in ("match", "unmatch", "error"))
                and verification.get("match") == count
                and verification.get("unmatch") == 0
                and verification.get("error") == 0
            )
            for tr in own_tables:
                tid = str(tr.get("pipeline_table_id") or "")
                current = current_tables.get(tid)
                if not tid:
                    current = next((t for t in expected if _table_identity(t) == _table_identity(tr)), None)
                    tid = str((current or {}).get("id") or "table:" + ".".join(_table_identity(tr)))
                evidence_table = {**(current or {}), **tr}
                # Current schema build state belongs to a later run; do not
                # use it to invalidate a proven previous publication.
                published = _published(evidence_table, run, meta, intents)
                check = _verdict(verification.get("status"))
                unmatch_count = verification.get("unmatch")
                error_count = verification.get("error")
                if check == "error" and type(unmatch_count) is int and unmatch_count > 0:
                    # A mixed result can contain both an unavailable count and
                    # a proven mismatch. Preserve that confirmed failure.
                    check = "failed"
                if partial_published_match and tr.get("status") == "success" and published is True:
                    check = "passed"
                if check == "passed" and not coverage:
                    check = "unknown"
                result = {"table_id": tid, "status": tr.get("status", "unknown"), "published": published,
                          "checks": {"reconciliation": check},
                          "reconciliation_status": verification.get("status"),
                          "reconciliation_unmatch_count": unmatch_count,
                          "reconciliation_error_count": error_count,
                          "source_table": tr.get("source_table"), "sink_table": tr.get("sink_table")}
                output["table_results"].append(result)
        if str(run.get("status") or "").lower() == "waiting_source" or _json(meta.get("readiness")).get("ready") is False:
            output["waiting_readiness"] = True
        source_wait = _source_wait(run, meta, check_by_id)
        if source_wait:
            output["source_wait"] = source_wait
            # The run gave up waiting before reading anything: its tables are
            # still owed by the source, not running (they stay 'pending').
            for result in output["table_results"]:
                if str(result.get("status") or "").lower() != "success":
                    result["status"] = "waiting_source"
        output_runs.append(output)

    advisories = []
    for row in schema_drifts:
        drift = _record(row)
        pid = str(drift.get("pipeline_id"))
        change = str(drift.get("change_type") or "").strip().lower()
        advisories.append({"kind": "pipeline_schema_drift", "pipeline_id": pid, "pipeline_name": pipe_by_id.get(pid, {}).get("name"),
                           "new_tables": int(change in {"add_table", "table_added", "new_table"}),
                           "added_columns": int(change in {"add", "add_column", "column_added"}),
                           "removed_columns": int(change in {"drop", "drop_column", "column_removed"}),
                           "modified_columns": int(change in {"type", "type_change", "nullable_change"}),
                           **{k: drift.get(k) for k in ("source_table", "column_name", "change_type", "severity", "resolution", "status", "detected_at")}})
    advisories.extend(_notification_advisories(notifications))
    return {"pipelines": output_pipes, "runs": output_runs, "observed_at": now,
            "window_start": window_start, "window_end": window_end,
            "schema_advisories": advisories, "warnings": []}


async def collect_digest_snapshot(db: Any, *, window_start: datetime, window_end: datetime,
                                  now: datetime | None = None, timezone_name: str = "Asia/Ho_Chi_Minh") -> dict[str, Any]:
    """Collect a bounded run window plus retry ancestors, with no writes.

    All queries must succeed. The runner reports collection failure instead
    of rendering a misleading empty/green digest from partial evidence.
    """
    from sqlalchemy import DateTime, cast, or_, select
    from app.models.pipeline import Pipeline
    from app.models.pipeline_operations import PipelineRevision
    from app.models.pipeline_run import PipelineRun
    from app.models.pipeline_table import BatchPublishIntent, PipelineTable, PipelineTableRun
    from app.models.snapshot import SnapshotFile, SnapshotInstance
    from app.models.batch_schema_drift import BatchSchemaDrift
    from app.modules.notifications.models import Notification
    from app.modules.settings.models import SystemSetting

    now = _time(now) or datetime.now(timezone.utc)
    # An envelope can predate midnight or survive a long source-readiness
    # wait. Ancestors recover the scheduled identity of late table retries.
    since = window_start - timedelta(days=2)
    pipes = list((await db.scalars(select(Pipeline))).all())
    tables = list((await db.scalars(select(PipelineTable))).all())
    revisions = list((await db.scalars(select(PipelineRevision).order_by(PipelineRevision.created_at))).all())
    runs = list((await db.scalars(select(PipelineRun).where(PipelineRun.created_at <= now, or_(
        PipelineRun.created_at >= since,
        PipelineRun.status.in_(["pending", "queued", "running", "waiting_source", "canceling"]),
    )))).all())
    seen = {r.id for r in runs}
    for _ in range(64):
        missing = {r.parent_run_id for r in runs if r.parent_run_id and r.parent_run_id not in seen}
        if not missing:
            break
        ancestors = list((await db.scalars(select(PipelineRun).where(PipelineRun.id.in_(missing)))).all())
        seen.update(missing)
        runs.extend(ancestors)
    else:
        raise ValueError("ETL digest retry ancestry exceeds 64 levels")
    run_ids = [r.id for r in runs]
    table_runs = list((await db.scalars(select(PipelineTableRun).where(PipelineTableRun.run_id.in_(run_ids)))).all()) if run_ids else []
    intents = list((await db.scalars(select(BatchPublishIntent).where(BatchPublishIntent.run_id.in_(run_ids)))).all()) if run_ids else []
    snapshots = list((await db.scalars(select(SnapshotInstance).where(SnapshotInstance.observed_at >= since))).all())
    snapshot_ids = [s.id for s in snapshots]
    files = list((await db.scalars(select(SnapshotFile).where(SnapshotFile.snapshot_id.in_(snapshot_ids)))).all()) if snapshot_ids else []
    drifts = list((await db.scalars(select(BatchSchemaDrift).where(BatchSchemaDrift.detected_at >= window_start, BatchSchemaDrift.detected_at < window_end))).all())
    notifications = (await db.execute(select(
        Notification.event_type, Notification.severity, Notification.resource_id,
        Notification.resource_name, Notification.event_metadata, Notification.created_at,
    ).where(Notification.event_type == "SCHEMA_CHANGE", Notification.created_at >= window_start,
            Notification.created_at < window_end))).mappings().all()
    first_seen = cast(SystemSetting.value["created_at"].astext, DateTime(timezone=True))
    ledger = list((await db.scalars(select(SystemSetting.value).where(
        SystemSetting.section == "etl_digest_advisory", first_seen >= window_start,
        first_seen < window_end,
    ))).all())
    notifications = [*notifications, *[_json(value) for value in ledger]]
    from app.models.connection import Connection
    from app.models.pipeline import PipelineReadinessCheck
    readiness_checks = (await db.execute(select(
        PipelineReadinessCheck.id, PipelineReadinessCheck.pipeline_id,
        PipelineReadinessCheck.pipeline_table_id, PipelineReadinessCheck.name,
        PipelineReadinessCheck.enabled, Connection.name.label("connection_name"),
    ).join(Connection, Connection.id == PipelineReadinessCheck.connection_id))).mappings().all()
    return normalize_digest_snapshot(pipes, tables, runs, table_runs, window_start=window_start,
        window_end=window_end, now=now, revisions=revisions, publish_intents=intents,
        snapshot_instances=snapshots, snapshot_files=files,
        schema_drifts=drifts, notifications=notifications, readiness_checks=readiness_checks,
        timezone_name=timezone_name)
