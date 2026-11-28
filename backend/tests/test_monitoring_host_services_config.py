"""System health lists services per host only from MONITORING_HOST_SERVICES.

The SR build mapped three customer host names in code; a customer's hosts have
other node_exporter instance labels, so the map now comes from .env.
"""
import pytest

from app.core.config import settings
from app.modules.monitoring import health_collector as hc


def test_empty_setting_means_no_map(monkeypatch):
    monkeypatch.setattr(settings, "MONITORING_HOST_SERVICES", "", raising=False)
    assert hc._host_service_map() == {}


def test_json_map_keeps_known_services_only(monkeypatch):
    monkeypatch.setattr(
        settings,
        "MONITORING_HOST_SERVICES",
        '{"etl-app": ["postgresql", "redis", "openmetadata"], "st-1": ["seatunnel"]}',
        raising=False,
    )
    assert hc._host_service_map() == {
        "etl-app": ["postgresql", "redis"],
        "st-1": ["seatunnel"],
    }


@pytest.mark.parametrize("raw", ["not json", "[1, 2]", '"x"'])
def test_invalid_setting_is_ignored(monkeypatch, raw):
    monkeypatch.setattr(settings, "MONITORING_HOST_SERVICES", raw, raising=False)
    assert hc._host_service_map() == {}


@pytest.mark.asyncio
async def test_collect_skips_probes_without_map(monkeypatch):
    monkeypatch.setattr(settings, "MONITORING_HOST_SERVICES", "", raising=False)
    metrics: dict = {"host_services": "stale"}
    await hc._collect_host_services(metrics)
    assert metrics["host_services"] is None
