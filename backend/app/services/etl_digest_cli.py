"""Container entry point for metadata-only ETL summaries and delivery."""
from __future__ import annotations

import argparse
import re
import asyncio
from datetime import datetime, timezone
import json
import sys

from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import settings
from app.modules.settings.models import SystemSetting


def parse_time(value):
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise ValueError("An explicit timezone is required")
    return result


async def configure(db, payload):
    from app.modules.settings.service import SettingsService
    from app.modules.notifications.digest_delivery import resolve_digest_destinations

    deployment = payload["deployment"]
    selected = payload["batch_destination_ids"]
    _token, _base, destinations = await resolve_digest_destinations(db, destination_ids=selected)
    if set(selected) != {d.id for d in destinations if d.verified}:
        raise ValueError("Every selected group must be enabled and verified")
    service = SettingsService(db)
    telegram = await service._load_section("telegram")
    before = await db.scalar(select(SystemSetting.value).where(
        SystemSetting.section == "etl_digest", SystemSetting.key == "routing_before_v1"))
    if before is None:
        await service.upsert_section("etl_digest", {"routing_before_v1": telegram.get("routing", {})})
    routing = dict(telegram.get("routing") or {})
    for route in ("batch", "snapshot_ssh", "dq", "drift", "reconcile", "transform"):
        previous = dict(routing.get(route) or {})
        outcomes = {key: {"success": False, "failure": False}
                    for key in previous.get("outcomes", {})}
        outcomes.update({key: {"success": False, "failure": True} for key in selected})
        routing[route] = {**previous, "destination_ids": selected, "success": False,
                          "failure": True, "outcomes": outcomes}
    # Catalog changes are persisted in the inbox and included in the digest.
    routing["catalog"] = {"destination_ids": [], "success": False, "failure": False}
    policy = {"enabled": True, "deployment": deployment,
              "cutoff": "07:30", "mode": "daily", "deadline_minutes": 360,
              "automatic_only": True, "report_daily_jobs_only": True,
              "schema_advisories_in_digest": True,
              "batch_destination_ids": selected,
              "operations_destination_ids": payload.get("operations_destination_ids"),
              "activated_at": datetime.now(timezone.utc).isoformat()}
    await service.upsert_section("telegram", {"routing": routing})
    await service.upsert_section("etl_digest", {"policy": policy})
    if hasattr(service, "commit"):
        await service.commit()
    else:
        # SR may run the older SettingsService which commits in upsert_section.
        await db.commit()
    return {"status": "configured", "deployment": deployment,
            "batch_groups": [d.name for d in destinations], "policy": policy}


async def rollback(db):
    from app.modules.settings.service import SettingsService
    from app.services.etl_digest_policy import load_digest_policy

    previous = await db.scalar(select(SystemSetting.value).where(
        SystemSetting.section == "etl_digest", SystemSetting.key == "routing_before_v1"))
    if not isinstance(previous, dict):
        raise ValueError("No saved routing exists")
    service = SettingsService(db)
    policy = await load_digest_policy(db)
    await service.upsert_section("telegram", {"routing": previous})
    await service.upsert_section("etl_digest", {"policy": {**policy, "enabled": False}})
    if hasattr(service, "commit"):
        await service.commit()
    else:
        await db.commit()
    return {"status": "restored", "digest_enabled": False}


async def run(args):
    engine = create_async_engine(settings.DATABASE_URL, pool_size=1, max_overflow=0,
                                 connect_args={"server_settings": {
                                     "statement_timeout": "20000",
                                     "application_name": "etl-digest"}})
    try:
        async with async_sessionmaker(engine, expire_on_commit=False)() as db:
            if args.action in {"collect", "collect_daily"}:
                from app.services.etl_digest_collector import collect_digest_snapshot
                from app.services.etl_digest_state import build_digest
                from app.services.etl_digest_policy import load_digest_policy
                now = parse_time(args.now) if args.now else datetime.now(timezone.utc)
                start, end = parse_time(args.start), parse_time(args.end)
                policy = await load_digest_policy(db)
                raw = await collect_digest_snapshot(db, window_start=start, window_end=end, now=now)
                if args.action == "collect_daily":
                    from app.services.etl_daily_jobs import build_daily_jobs
                    result = build_daily_jobs(pipelines=raw["pipelines"], runs=raw["runs"],
                                              now=now, deployment=args.deployment,
                                              observed_at=raw["observed_at"],
                                              report_date=args.report_date,
                                              default_deadline_minutes=int(policy.get("deadline_minutes", 360)))
                else:
                    result = build_digest(pipelines=raw["pipelines"], runs=raw["runs"],
                                          now=now, window_start=start, window_end=end,
                                          deployment=args.deployment,
                                          observed_at=raw["observed_at"],
                                          default_deadline_minutes=int(policy.get("deadline_minutes", 360)))
                result.update(schema_advisories=raw.get("schema_advisories", []),
                              collector_warnings=raw.get("warnings", []),
                              cdc=raw.get("cdc", {}), detail_url=settings.APP_BASE_URL.rstrip("/") + "/pipelines")
                return result
            if args.action == "rollback":
                return await rollback(db)
            payload = json.load(sys.stdin)
            if args.action == "configure":
                return await configure(db, payload)
            if args.action == "send":
                from app.modules.notifications.digest_delivery import deliver_digest
                return await deliver_digest(db, **payload)
            raise ValueError("Unsupported action")
    finally:
        # SettingsService caches Redis connections by loop; close these before
        # asyncio.run closes the short-lived CLI loop.
        from app.modules.settings import service as settings_service
        clients = getattr(settings_service, "_REDIS_BY_LOOP", {})
        client = clients.pop(asyncio.get_running_loop(), None)
        if client is not None:
            await client.aclose()
        await engine.dispose()


def _deployment_label(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,16}", value or ""):
        raise argparse.ArgumentTypeError("1-16 letters, digits, '-' or '_'")
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("collect", "collect_daily", "send", "configure", "rollback"))
    # Label shown in the report (ETL_DIGEST_LABEL on the host).
    parser.add_argument("--deployment", type=_deployment_label, default="ETL")
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--now")
    parser.add_argument("--report-date")
    args = parser.parse_args()
    try:
        result = asyncio.run(run(args))
    except Exception as exc:
        # DSNs/provider request URLs may contain credentials: return only type.
        print(json.dumps({"status": "error", "error_type": type(exc).__name__}))
        raise SystemExit(1)
    print(json.dumps(result, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
