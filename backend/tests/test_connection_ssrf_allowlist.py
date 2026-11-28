"""Connection tests reach private addresses only inside the source networks.

Before: the guard was all-or-nothing — production had to turn it off
(ALLOW_INTERNAL_DB_TEST=true) because every source lives on a private
network, which also let a connection test probe the platform's own Docker
networks and the rest of the LAN.
"""
import pytest

from app.services import connection_service as cs


@pytest.fixture(autouse=True)
def _guard_on(monkeypatch):
    monkeypatch.setattr(cs.settings, "ALLOW_INTERNAL_DB_TEST", False)
    monkeypatch.setattr(cs.settings, "INTERNAL_DB_ALLOWED_CIDRS", "10.10.0.0/16, 10.20.0.0/16")


def _resolve_to(monkeypatch, ip):
    monkeypatch.setattr(cs.socket, "gethostbyname", lambda _h: ip)


def test_a_source_inside_the_allowed_networks_passes(monkeypatch):
    _resolve_to(monkeypatch, "10.20.16.60")
    assert cs._validate_host_not_internal("oracle-src") is None


@pytest.mark.parametrize("ip", ["172.18.0.5", "192.168.1.10", "10.200.0.1"])
def test_a_private_address_outside_them_is_refused(monkeypatch, ip):
    _resolve_to(monkeypatch, ip)
    assert "INTERNAL_DB_ALLOWED_CIDRS" in cs._validate_host_not_internal("x")


@pytest.mark.parametrize("ip", ["127.0.0.1", "169.254.169.254", "0.0.0.0", "224.0.0.1"])
def test_loopback_metadata_and_multicast_are_always_refused(monkeypatch, ip):
    monkeypatch.setattr(cs.settings, "INTERNAL_DB_ALLOWED_CIDRS", "0.0.0.0/0")
    _resolve_to(monkeypatch, ip)
    assert cs._validate_host_not_internal("x") is not None


def test_a_public_address_passes(monkeypatch):
    _resolve_to(monkeypatch, "8.8.8.8")
    assert cs._validate_host_not_internal("x") is None


def test_a_bad_cidr_is_ignored_not_fatal(monkeypatch):
    monkeypatch.setattr(cs.settings, "INTERNAL_DB_ALLOWED_CIDRS", "not-a-cidr,10.20.0.0/16")
    _resolve_to(monkeypatch, "10.20.1.1")
    assert cs._validate_host_not_internal("x") is None


def test_development_switch_skips_the_guard(monkeypatch):
    monkeypatch.setattr(cs.settings, "ALLOW_INTERNAL_DB_TEST", True)
    _resolve_to(monkeypatch, "127.0.0.1")
    assert cs._validate_host_not_internal("x") is None
