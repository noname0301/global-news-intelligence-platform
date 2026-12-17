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


@pytest.mark.parametrize("speed", [0, -2])
def test_invalid_speed(speed):
    with pytest.raises(ValueError):
        Pacer(speed=speed)


def test_set_speed_reanchors_at_the_next_batch():
    clock = FakeClock()
    p = Pacer(speed=900, clock=clock, wait=clock.wait)       # one 15-min batch per second
    p.start_batch("20260101000000", 1)
    send_times(p, clock, 1)
    p.set_speed(90)                                           # ten times slower from the next batch on
    p.start_batch("20260101001500", 1)
    first = send_times(p, clock, 1)[0]
    assert first == pytest.approx(100.0)                      # no catch-up burst, no wait: starts now
    p.start_batch("20260101003000", 1)
    assert send_times(p, clock, 1)[0] - first == pytest.approx(10.0)   # then 900 s of GDELT time = 10 s


def test_set_speed_to_unlimited():
    clock = FakeClock()
    p = Pacer(speed=1, clock=clock, wait=clock.wait)
    p.set_speed(None)
    p.start_batch("20260101000000", 3)
    assert send_times(p, clock, 3) == [100.0] * 3
