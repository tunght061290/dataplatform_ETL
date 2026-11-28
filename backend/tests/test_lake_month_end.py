"""Past months keep their last day only; the current month keeps every day.

BI_OCDM_SYS_DWD_GEO_RVN_MTD_D is month-to-date per day: the lake held 56 days,
4.47 billion rows (19/10/2026), where a past month needs its last day only.
"""
from __future__ import annotations

from datetime import date

from orchestration.assets import _lake_month_end as me

TODAY = date(2026, 10, 19)


def _days(*values):
    return [(v, v) for v in values]


def test_past_months_keep_their_last_day_and_this_month_keeps_all():
    plan = me.plan_month_end(
        _days(20260830, 20260831, 20260901, 20260915, 20260930, 20261001, 20261017), TODAY,
    )
    assert plan.keep == [20260831, 20260930, 20261001, 20261017]
    assert plan.drop == [20260830, 20260901, 20260915]
    assert plan.blocked == []


def test_a_month_whose_last_slice_has_not_landed_keeps_its_newest_day():
    plan = me.plan_month_end(_days(20260928, 20260929, 20261001), TODAY)
    assert plan.keep == [20260929, 20261001] and plan.drop == [20260928]
    # Next month the real last day is in, and the stand-in goes.
    plan = me.plan_month_end(_days(20260929, 20260930, 20261001), TODAY)
    assert plan.drop == [20260929]


def test_a_file_spanning_several_days_is_never_rewritten():
    plan = me.plan_month_end([(20260901, 20260903), (20260910, 20260910), (20260930, 20260930)], TODAY)
    assert plan.drop == [20260910]
    assert plan.blocked == [20260901, 20260903]
    assert 20260930 in plan.keep


def test_values_that_are_not_days_are_kept():
    plan = me.plan_month_end(_days(0, 202609, 20260915, 20260930), TODAY)
    assert 0 in plan.keep and 202609 in plan.keep and plan.drop == [20260915]


def test_the_setting_names_table_and_column(monkeypatch):
    monkeypatch.setattr(
        me.settings, "LAKE_MONTH_END_RETENTION",
        " BI_OCDM_SYS_DWD_GEO_RVN_MTD_D:DAY_KEY , broken, X:Y",
    )
    assert me.configured_tables() == [("BI_OCDM_SYS_DWD_GEO_RVN_MTD_D", "DAY_KEY"), ("X", "Y")]
    monkeypatch.setattr(me.settings, "LAKE_MONTH_END_RETENTION", "")
    assert me.configured_tables() == []


def test_a_table_whose_files_lack_bounds_is_left_alone(monkeypatch):
    class _Field:
        field_id, field_type = 7, None

    class _File:
        lower_bounds, upper_bounds = {}, {}

    class _Task:
        file = _File()

    class _Scan:
        def plan_files(self):
            return [_Task()]

    class _Schema:
        def find_field(self, name):
            return _Field()

    class _Table:
        def schema(self):
            return _Schema()

        def scan(self):
            return _Scan()

        def delete(self, **kw):  # pragma: no cover - must not be reached
            raise AssertionError("deleted from a table without bounds")

    class _Catalog:
        def load_table(self, ident):
            return _Table()

    import app.integrations.iceberg_client as ic

    monkeypatch.setattr(ic, "get_iceberg_catalog", lambda: _Catalog())
    out = me.prune_table("ns.T", "DAY_KEY", TODAY, apply=True, info=lambda m: None)
    assert "skipped" in out
