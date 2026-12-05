import pytest

from ingestion.pacing import Pacer


class FakeClock:
    """Virtual time: wait() advances the clock instead of sleeping."""

    def __init__(self, overshoot=0.0):
        self.t = 100.0
        self.overshoot = overshoot  # simulate OS timers that wake up late

    def __call__(self):
        return self.t

    def wait(self, seconds):
        self.t += seconds + self.overshoot


def send_times(pacer, clock, n, work=0.0):
    times = []
    for _ in range(n):
        pacer.before_send()
        times.append(clock.t)
        clock.t += work  # time spent producing one message
    return times


def test_unlimited_never_waits():
    clock = FakeClock()
    p = Pacer(clock=clock, wait=clock.wait)
    p.start_batch("20260101000000", 1000)
    assert send_times(p, clock, 1000) == [100.0] * 1000
    assert p.mode == "unlimited"


def test_rate_mode_average_rate():
    clock = FakeClock()
    p = Pacer(rate=100, clock=clock, wait=clock.wait)
    p.start_batch("20260101000000", 1001)
    times = send_times(p, clock, 1001)
    assert times[-1] - times[0] == pytest.approx(10.0, abs=0.01)  # 1000 gaps at 100 msg/s


def test_rate_mode_holds_rate_despite_timer_overshoot():
    clock = FakeClock(overshoot=0.015)  # every wait lasts 15 ms too long, as on Windows
    p = Pacer(rate=3000, clock=clock, wait=clock.wait)
    times = send_times(p, clock, 30001)
    assert 30000 / (times[-1] - times[0]) == pytest.approx(3000, rel=0.01)


def test_rate_mode_burst_after_stall_is_bounded():
    clock = FakeClock()
    p = Pacer(rate=10, clock=clock, wait=clock.wait)
    send_times(p, clock, 5)
    clock.t += 60  # producer stalled for a minute
    times = send_times(p, clock, 11)
    assert sum(t == times[0] for t in times) == 3  # burst of at most ~0.25 s worth of messages
    assert times[-1] - times[0] == pytest.approx(0.75, abs=0.01)  # then back to 10 msg/s


def test_speed_mode_spreads_batch_evenly_and_keeps_gdelt_spacing():
    clock = FakeClock()
    p = Pacer(speed=180, clock=clock, wait=clock.wait)  # 900 s / 180 = 5 s per batch
    p.start_batch("20260101000000", 500)
    b1 = send_times(p, clock, 500)
    p.start_batch("20260101001500", 250)
    b2 = send_times(p, clock, 250)
    assert b1[0] == 100.0
    assert b1[-1] == pytest.approx(100.0 + 5.0 * 499 / 500, abs=0.01)  # spread over 5 s
    assert b2[0] == pytest.approx(105.0, abs=0.01)  # next batch starts 900/180 s later
    assert b2[-1] - b2[0] == pytest.approx(5.0 * 249 / 250, abs=0.01)


def test_speed_mode_keeps_gaps_for_missing_batches():
    clock = FakeClock()
    p = Pacer(speed=900, clock=clock, wait=clock.wait)  # 1 s per batch
    p.start_batch("20260101000000", 10)
    send_times(p, clock, 10)
    p.start_batch("20260101010000", 10)  # one hour later: 3 batches missing
    assert send_times(p, clock, 1)[0] == pytest.approx(104.0, abs=0.01)


def test_speed_mode_catches_up_and_reports_lag():
    clock = FakeClock()
    p = Pacer(speed=900, clock=clock, wait=clock.wait)  # schedule: 100 msgs over 1 s
    p.start_batch("20260101000000", 100)
    send_times(p, clock, 100, work=0.05)  # each send takes 50 ms -> needs 5 s
    assert p.max_lag == pytest.approx(5.0 - 0.05 - 0.99, abs=0.02)
    p.start_batch("20260101001500", 10)  # scheduled at t=101, we are at t=105
    times = send_times(p, clock, 2)
    assert times[1] - times[0] == pytest.approx(0.0)  # behind schedule -> no waiting


@pytest.mark.parametrize("kwargs", [{"rate": 1, "speed": 1}, {"rate": 0}, {"speed": -2}])
def test_invalid_arguments(kwargs):
    with pytest.raises(ValueError):
        Pacer(**kwargs)
