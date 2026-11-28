"""The no-progress watchdog counts a rise since the last poll, not a new maximum."""
from orchestration.assets.seatunnel import _counters_advanced


def test_the_first_poll_is_a_baseline():
    assert _counters_advanced(None, (10, 10)) is False


def test_a_rise_of_either_counter_is_progress():
    assert _counters_advanced((10, 10), (10, 11)) is True
    assert _counters_advanced((10, 10), (11, 10)) is True
    assert _counters_advanced((10, 10), (10, 10)) is False


def test_a_finished_sub_pipeline_leaving_the_counters_is_not_a_stall():
    # 06/10: DBTB + CHITIET_NO in one job. CHITIET_NO's 17M rows left the job's
    # counters when it finished; DBTB kept writing below the old total.
    before_finish = (59_100_000, 59_100_000)
    after_finish = (42_000_000, 42_000_000)
    assert _counters_advanced(before_finish, after_finish) is False
    assert _counters_advanced(after_finish, (42_280_000, 42_280_000)) is True
