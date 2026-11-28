"""The worker raises its open-file soft limit (HRM loads need ~1,500 fds)."""
import resource

from app.core import process_limits


def test_soft_limit_is_raised_but_never_above_hard(monkeypatch):
    calls = []
    monkeypatch.setattr(resource, "getrlimit", lambda _: (1024, 524288))
    monkeypatch.setattr(resource, "setrlimit", lambda _, limits: calls.append(limits))
    assert process_limits.raise_open_file_limit() == 65536
    assert calls == [(65536, 524288)]


def test_a_lower_hard_limit_caps_the_target(monkeypatch):
    calls = []
    monkeypatch.setattr(resource, "getrlimit", lambda _: (1024, 4096))
    monkeypatch.setattr(resource, "setrlimit", lambda _, limits: calls.append(limits))
    assert process_limits.raise_open_file_limit() == 4096
    assert calls == [(4096, 4096)]


def test_an_already_high_limit_is_left_alone(monkeypatch):
    monkeypatch.setattr(resource, "getrlimit", lambda _: (100000, 524288))
    monkeypatch.setattr(resource, "setrlimit", lambda *_: (_ for _ in ()).throw(AssertionError("must not change")))
    assert process_limits.raise_open_file_limit() == 100000


def test_a_refusal_keeps_the_old_limit(monkeypatch):
    monkeypatch.setattr(resource, "getrlimit", lambda _: (1024, 524288))

    def _deny(*_):
        raise ValueError("not permitted")

    monkeypatch.setattr(resource, "setrlimit", _deny)
    assert process_limits.raise_open_file_limit() == 1024
