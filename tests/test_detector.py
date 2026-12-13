from datetime import datetime

import pytest

from app.detector import (
    _decay_update,
    _effective_stddev,
    check_anomaly,
    current_zscores,
    synthetic_anomalous_sample,
)
from app.market_hours import MARKET_TZ
from app.models import TickerBaseline


def _tick(db_session, price, volume=1000.0, bid=99.5, ask=100.5, zscore_threshold=3.0, stale_threshold=3):
    return check_anomaly(
        db_session, "AAPL", price=price, volume=volume, bid=bid, ask=ask,
        zscore_threshold=zscore_threshold, stale_threshold=stale_threshold,
    )


def test_effective_stddev_floors_near_zero_variance():
    assert _effective_stddev(stddev=0.0, scale=100.0) == 100.0 * 0.0005


def test_effective_stddev_keeps_real_stddev_when_above_the_floor():
    assert _effective_stddev(stddev=5.0, scale=100.0) == 5.0


def test_decay_update_warm_up_is_a_plain_average():
    # Long half-life, so every step is in warm-up (alpha_n = 1/n): plain mean and population variance
    values = [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]
    mean, variance = 0.0, 0.0
    for n, value in enumerate(values, start=1):
        mean, variance = _decay_update(mean, variance, n, value, half_life=1000)
    assert mean == pytest.approx(5.0)
    assert variance == pytest.approx(4.0)


def test_decay_update_follows_a_level_shift():
    # Cumulative stats after 50 at 100 and 10 at 200 would sit near 116.7
    mean, variance = 0.0, 0.0
    for n, value in enumerate([100.0] * 50 + [200.0] * 10, start=1):
        mean, variance = _decay_update(mean, variance, n, value, half_life=2)
    assert mean > 195.0


def test_check_anomaly_first_tick_seeds_baseline_without_flagging(db_session):
    result = _tick(db_session, price=100.0)
    assert result.is_anomaly is False
    assert result.kind == "none"
    baseline = db_session.get(TickerBaseline, "AAPL")
    assert baseline is not None
    assert baseline.sample_count == 1


def test_check_anomaly_does_not_trigger_before_enough_samples(db_session):
    # Seed tick (count=1) + 3 normal ticks (count->4). A big deviation on
    # the next tick brings count to 5, but enough_samples requires >5, so
    # it must not trigger even though the z-score itself would be huge.
    _tick(db_session, price=100.0)
    for price in [100.1, 99.9, 100.05]:
        _tick(db_session, price=price)
    result = _tick(db_session, price=500.0)
    assert result.is_anomaly is False
    assert db_session.get(TickerBaseline, "AAPL").sample_count == 5


def test_check_anomaly_triggers_price_signal_past_threshold(db_session):
    # Seed tick + 4 normal ticks brings count to 5; the next tick brings
    # it to 6 (>5), so the gate opens and the big deviation should trigger.
    _tick(db_session, price=100.0)
    for price in [100.1, 99.9, 100.05, 99.95]:
        _tick(db_session, price=price)
    result = _tick(db_session, price=500.0)
    assert result.is_anomaly is True
    assert "price" in result.kind
    assert db_session.get(TickerBaseline, "AAPL").sample_count == 6


def test_check_anomaly_flags_stale_after_threshold_unchanged_zero_volume_ticks(db_session):
    _tick(db_session, price=100.0)
    for price in [100.1, 99.9, 100.05, 99.95]:
        _tick(db_session, price=price)
    result = None
    for _ in range(3):
        result = _tick(db_session, price=99.95, volume=0.0)
    assert result.stale is True
    assert "stale" in result.kind


def test_current_zscores_is_empty_before_two_samples():
    baseline = TickerBaseline(ticker="AAPL", mean=100.0, variance=0.0, sample_count=1, last_price=100.0)
    assert current_zscores(baseline) == {}


def test_synthetic_anomalous_sample_errors_with_no_baseline(db_session):
    result = synthetic_anomalous_sample(db_session, "AAPL", zscore_threshold=3.0)
    assert result == {"error": "no_baseline", "sample_count": 0}


def test_synthetic_anomalous_sample_errors_with_insufficient_samples(db_session):
    _tick(db_session, price=100.0)
    _tick(db_session, price=100.1)
    result = synthetic_anomalous_sample(db_session, "AAPL", zscore_threshold=3.0)
    assert result == {"error": "insufficient_samples", "sample_count": 2}


def test_synthetic_anomalous_sample_price_kind_lands_past_threshold(db_session):
    _tick(db_session, price=100.0)
    for price in [100.1, 99.9, 100.05, 99.95, 100.02]:
        _tick(db_session, price=price)
    result = synthetic_anomalous_sample(db_session, "AAPL", zscore_threshold=3.0, kind="price")
    assert result["kind"] == "price"
    assert result["z_score"] > 3.0


def test_synthetic_anomalous_sample_does_not_mutate_the_baseline(db_session):
    _tick(db_session, price=100.0)
    for price in [100.1, 99.9, 100.05, 99.95, 100.02]:
        _tick(db_session, price=price)
    before = db_session.get(TickerBaseline, "AAPL").sample_count
    synthetic_anomalous_sample(db_session, "AAPL", zscore_threshold=3.0, kind="volume")
    after = db_session.get(TickerBaseline, "AAPL").sample_count
    assert before == after


def ny(*args):
    """A New York-local aware datetime, e.g. ny(2026, 10, 21, 12, 0)."""
    return datetime(*args, tzinfo=MARKET_TZ)


def _tick_at(db_session, now, price, volume=1000.0):
    return check_anomaly(
        db_session, "AAPL", price=price, volume=volume, bid=price - 0.5, ask=price + 0.5,
        zscore_threshold=3.0, stale_threshold=3, now=now,
    )


def _seed_wednesday(db_session):
    """Seven quiet polls Wednesday 2026-10-21 from 15:30 to 15:59, last price 100.0."""
    polls = [(30, 100.0), (35, 100.1), (40, 99.9), (45, 100.05), (50, 99.95), (55, 100.02), (59, 100.0)]
    for minute, price in polls:
        _tick_at(db_session, ny(2026, 10, 21, 15, minute), price)


def _learned_baseline(db_session, gap_variance):
    """A ticker with 10 sessions of overnight gaps (mean 0.5%) and a last poll Wednesday 15:55."""
    db_session.add(
        TickerBaseline(
            ticker="AAPL", mean=100.0, variance=0.25, volume_mean=1000.0, volume_variance=100.0,
            spread_mean=1.0, spread_variance=0.01, delta_mean=0.1, delta_variance=0.01,
            last_price=100.0, last_volume=1000.0, last_spread=1.0, stale_count=0, sample_count=50,
            last_polled_at=ny(2026, 10, 21, 15, 55), gap_mean=0.005, gap_variance=gap_variance, gap_count=10,
        )
    )
    db_session.commit()


def test_one_percent_gap_fires_nothing_and_skips_the_delta_baseline(db_session):
    _seed_wednesday(db_session)
    before = db_session.get(TickerBaseline, "AAPL")
    delta_mean, delta_variance = before.delta_mean, before.delta_variance
    result = _tick_at(db_session, ny(2026, 10, 22, 9, 30), 101.0)
    assert "price" not in result.kind and "volatility" not in result.kind
    assert result.is_anomaly is False
    assert result.drift["learning"] is True
    assert result.drift["gap_pct"] == pytest.approx(0.01)
    after = db_session.get(TickerBaseline, "AAPL")
    assert (after.delta_mean, after.delta_variance) == (delta_mean, delta_variance)


def test_drift_fallback_fires_at_two_and_a_half_percent(db_session):
    _seed_wednesday(db_session)
    result = _tick_at(db_session, ny(2026, 10, 22, 9, 30), 102.5)
    assert result.is_anomaly is True
    assert "afterhours_drift" in result.kind
    assert result.drift["z"] is None


def test_drift_fallback_quiet_at_one_and_a_half_percent(db_session):
    _seed_wednesday(db_session)
    assert "afterhours_drift" not in _tick_at(db_session, ny(2026, 10, 22, 9, 30), 101.5).kind


def test_learned_drift_fires_on_an_unusual_gap(db_session):
    _learned_baseline(db_session, gap_variance=0.002**2)
    result = _tick_at(db_session, ny(2026, 10, 22, 9, 35), 101.5)  # gap 1.5%: z = (0.015 - 0.005) / 0.002 = 5
    assert "afterhours_drift" in result.kind
    assert result.drift["z"] == pytest.approx(5.0)
    assert result.drift["learning"] is False


def test_learned_drift_quiet_on_a_normal_gap(db_session):
    _learned_baseline(db_session, gap_variance=0.002**2)
    assert "afterhours_drift" not in _tick_at(db_session, ny(2026, 10, 22, 9, 35), 100.6).kind  # z = 0.5


def test_drift_with_zero_gap_variance_uses_the_floor(db_session):
    _learned_baseline(db_session, gap_variance=0.0)
    result = _tick_at(db_session, ny(2026, 10, 22, 9, 35), 100.5)
    assert result.drift["z"] < float("inf")


def test_gap_baseline_updates_once_per_session(db_session):
    _seed_wednesday(db_session)
    _tick_at(db_session, ny(2026, 10, 22, 9, 30), 101.0)
    _tick_at(db_session, ny(2026, 10, 22, 9, 35), 101.1)
    assert db_session.get(TickerBaseline, "AAPL").gap_count == 1


def test_mid_session_poll_is_not_first_of_session(db_session):
    _seed_wednesday(db_session)
    assert _tick_at(db_session, ny(2026, 10, 22, 9, 30), 101.0).drift is not None
    assert _tick_at(db_session, ny(2026, 10, 22, 9, 35), 101.1).drift is None


def test_first_poll_after_seed_runs_no_drift_check(db_session):
    _tick_at(db_session, ny(2026, 10, 22, 9, 30), 100.0)  # seed: no previous session
    assert _tick_at(db_session, ny(2026, 10, 22, 9, 35), 103.0).drift is None


def test_synthetic_drift_learning_uses_twice_the_fallback(db_session):
    _seed_wednesday(db_session)
    result = synthetic_anomalous_sample(db_session, "AAPL", zscore_threshold=3.0, kind="afterhours_drift")
    assert result["learning"] is True
    assert result["value"] == pytest.approx(0.04)
    assert result["previous_price"] == 100.0


def test_synthetic_drift_learned_lands_past_threshold(db_session):
    _learned_baseline(db_session, gap_variance=0.002**2)
    result = synthetic_anomalous_sample(db_session, "AAPL", zscore_threshold=3.0, kind="afterhours_drift")
    assert result["learning"] is False
    assert result["z_score"] == pytest.approx(4.0)  # threshold + 1, same as the other kinds


def test_learned_drift_quiet_when_the_open_is_calmer_than_usual(db_session):
    _learned_baseline(db_session, gap_variance=0.001**2)
    result = _tick_at(db_session, ny(2026, 10, 22, 9, 35), 100.0)  # gap 0%: 5 std devs *below* the usual 0.5%
    assert "afterhours_drift" not in result.kind