"""Anomaly detection: an exponentially decayed mean and variance applied to four
independent per-ticker series (price, volume, spread, tick-to-tick delta),
plus a separate stale/halted-quote check. See `check_anomaly` for the
live detection path and `synthetic_anomalous_sample` for the read-only
path used by the manual test-trigger endpoint. The first poll of each
session also runs the after-hours drift check (`_check_drift`).
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone

from sqlalchemy.orm import Session

from app.config import settings
from app.market_hours import latest_session_open
from app.models import TickerBaseline


@dataclass
class AnomalyResult:
    """Outcome of a single `check_anomaly` (or synthetic-test) call.

    Attributes
    ----------
    is_anomaly : bool
    z_score : float
        Max z-score across triggered signals (0.0 if stale-only).
    kind : str
        "+"-joined triggered signal names, "stale", or "none".
    signals : dict of str to float
        Every computed z-score, not just the triggered ones.
    stale : bool
    stale_count : int
    baseline_snapshot : dict
        Mean/stddev per series at this point, for alert context capture.
    drift : dict or None
        Set on the first poll of a session: `gap_pct`, `previous_price`,
        `z` (None while the ticker is still learning) and `learning`.
    """

    is_anomaly: bool
    z_score: float
    kind: str
    signals: dict[str, float] = field(default_factory=dict)
    stale: bool = False
    stale_count: int = 0
    baseline_snapshot: dict = field(default_factory=dict)
    drift: dict | None = None


def _effective_stddev(stddev: float, scale: float) -> float:
    """Floor a baseline stddev relative to the metric's own scale.

    Without this, a baseline with near-zero real variance (e.g. a
    data-quality issue, or a market that's been closed) turns any
    ordinary tick into a z-score in the millions/billions - dividing a
    real delta by a near-zero denominator, not a genuine anomaly.

    Parameters
    ----------
    stddev : float
        The baseline's actual sample standard deviation.
    scale : float
        Reference magnitude (typically the current price) the floor is
        computed relative to.

    Returns
    -------
    float
        `max(stddev, scale * settings.min_stddev_fraction)`.
    """
    return max(stddev, scale * settings.min_stddev_fraction)


def _decay_update(mean: float, variance: float, count: int, value: float, half_life: float) -> tuple[float, float]:
    """One step of an exponentially decayed mean and variance.

    Each update gives the new value a fixed weight `alpha`, set by the
    half-life, so a reading's influence halves every `half_life` updates.
    Early on, `1 / count` is larger than `alpha`; using the larger of the
    two makes the first updates a plain running average (so the first
    reading doesn't dominate), switching to pure decay after about
    `1 / alpha` updates.

    Parameters
    ----------
    mean : float
        Mean before this update.
    variance : float
        Variance before this update.
    count : int
        Sample count *after* including `value`.
    value : float
        The new observation.
    half_life : float
        Updates for a reading's weight to halve.

    Returns
    -------
    tuple of (float, float)
        Updated (mean, variance).
    """
    alpha = max(1 - 0.5 ** (1 / half_life), 1 / count)
    diff = value - mean
    new_mean = mean + alpha * diff
    new_variance = (1 - alpha) * (variance + alpha * diff * diff)
    return new_mean, new_variance


def _as_utc(moment: datetime) -> datetime:
    """Treat a naive datetime as UTC. SQLite (in tests) drops the timezone
    on the way back out, and every time stored here is UTC."""
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=timezone.utc)


def _check_drift(baseline: TickerBaseline, price: float, zscore_threshold: float) -> tuple[dict, bool]:
    """Score the overnight gap on the first poll of a session, then fold
    it into the ticker's gap baseline (check first, then update).

    Until the ticker has `afterhours_drift_min_sessions` sessions of
    history, a gap fires at the fixed `afterhours_drift_fallback_pct`;
    after that it is a z-score against the ticker's own normal gap.

    Parameters
    ----------
    baseline : TickerBaseline
        `last_price` is still the previous session's last price.
    price : float
        The opening price.
    zscore_threshold : float

    Returns
    -------
    tuple of (dict, bool)
        The `AnomalyResult.drift` details, and whether the alert fires.
    """
    gap_pct = abs(price - baseline.last_price) / baseline.last_price
    if baseline.gap_count >= settings.afterhours_drift_min_sessions:
        # One-sided: gap_pct is already a size, so only a bigger-than-usual gap is unusual
        z = (gap_pct - baseline.gap_mean) / _effective_stddev(baseline.gap_stddev, 1.0)
        fired = z >= zscore_threshold
    else:
        z = None
        fired = gap_pct >= settings.afterhours_drift_fallback_pct

    baseline.gap_count += 1
    baseline.gap_mean, baseline.gap_variance = _decay_update(
        baseline.gap_mean, baseline.gap_variance, baseline.gap_count, gap_pct, settings.gap_half_life_sessions
    )
    drift = {"gap_pct": gap_pct, "previous_price": baseline.last_price, "z": z, "learning": z is None}
    return drift, fired


def check_anomaly(
    db: Session,
    ticker: str,
    price: float,
    volume: float,
    bid: float,
    ask: float,
    zscore_threshold: float,
    stale_threshold: int,
    now: datetime | None = None,
) -> AnomalyResult:
    """Compare a new tick against the ticker's baseline, then update it.

    Compares price, volume, bid/ask spread, and tick-to-tick change
    magnitude against the baseline BEFORE folding them in, then updates
    all four via _decay_update. Checking first matters: scoring
    against a baseline that already includes the current point would
    dampen the very deviation we're trying to detect.

    All four series share one sample_count, since they're always observed
    together (one poll = one price + volume + bid + ask reading).

    The first poll of a session measures the overnight gap, not a
    5-minute move, so it skips the price and volatility signals and the
    delta update, and runs the after-hours drift check instead.

    Parameters
    ----------
    db : sqlalchemy.orm.Session
    ticker : str
    price : float
    volume : float
    bid : float
    ask : float
    zscore_threshold : float
        Threshold above which a signal counts as anomalous. Passed in
        (from RuntimeConfig, via the caller) rather than read from
        settings directly, so it can be adjusted live from the dashboard
        without a restart.
    stale_threshold : int
        Consecutive unchanged-tick count above which the ticker is
        flagged as stale/halted.
    now : datetime, optional
        When this poll ran, by default the current time. Decides whether
        this is the first poll of a session.

    Returns
    -------
    AnomalyResult
    """
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    spread = ask - bid
    baseline = db.get(TickerBaseline, ticker)
    if baseline is None:
        baseline = TickerBaseline(
            ticker=ticker,
            mean=price,
            variance=0.0,
            volume_mean=volume,
            volume_variance=0.0,
            spread_mean=spread,
            spread_variance=0.0,
            delta_mean=0.0,
            delta_variance=0.0,
            last_price=price,
            last_volume=volume,
            last_spread=spread,
            stale_count=0,
            sample_count=1,
            last_polled_at=now,
        )
        db.add(baseline)
        db.commit()
        return AnomalyResult(is_anomaly=False, z_score=0.0, kind="none")

    previous_price = baseline.last_price if baseline.last_price is not None else price
    delta = abs(price - previous_price)
    is_stale_tick = price == previous_price and volume == 0
    first_of_session = (
        baseline.last_polled_at is not None and _as_utc(baseline.last_polled_at) < latest_session_open(now)
    )

    drift, drift_fired = None, False
    if first_of_session and baseline.last_price:
        drift, drift_fired = _check_drift(baseline, price, zscore_threshold)

    signals: dict[str, float] = {}
    if baseline.sample_count >= 2:
        if not first_of_session:
            signals["price"] = abs(price - baseline.mean) / _effective_stddev(baseline.stddev, price)
        signals["volume"] = abs(volume - baseline.volume_mean) / _effective_stddev(
            baseline.volume_stddev, max(volume, 1.0)
        )
        signals["spread"] = abs(spread - baseline.spread_mean) / _effective_stddev(
            baseline.spread_stddev, max(price, 1.0)
        )
        if not first_of_session:
            signals["volatility"] = abs(delta - baseline.delta_mean) / _effective_stddev(
                baseline.delta_stddev, max(price, 1.0)
            )

    baseline.sample_count += 1
    half_life = settings.baseline_half_life_polls
    n = baseline.sample_count
    baseline.mean, baseline.variance = _decay_update(baseline.mean, baseline.variance, n, price, half_life)
    baseline.volume_mean, baseline.volume_variance = _decay_update(
        baseline.volume_mean, baseline.volume_variance, n, volume, half_life
    )
    baseline.spread_mean, baseline.spread_variance = _decay_update(
        baseline.spread_mean, baseline.spread_variance, n, spread, half_life
    )
    if not first_of_session:
        baseline.delta_mean, baseline.delta_variance = _decay_update(
            baseline.delta_mean, baseline.delta_variance, n, delta, half_life
        )
    baseline.last_price = price
    baseline.last_volume = volume
    baseline.last_spread = spread
    baseline.stale_count = baseline.stale_count + 1 if is_stale_tick else 0
    baseline.last_polled_at = now
    db.commit()

    enough_samples = baseline.sample_count > 5
    triggered = [name for name, z in signals.items() if enough_samples and z >= zscore_threshold]
    if drift is not None and drift["z"] is not None:
        signals["afterhours_drift"] = drift["z"]
    if drift_fired:
        triggered.insert(0, "afterhours_drift")
    is_stale = enough_samples and baseline.stale_count >= stale_threshold

    if is_stale:
        kind = "+".join(triggered + ["stale"]) if triggered else "stale"
    elif triggered:
        kind = "+".join(triggered)
    else:
        kind = "none"

    return AnomalyResult(
        is_anomaly=bool(triggered) or is_stale,
        z_score=max((signals.get(name, 0.0) for name in triggered), default=0.0),
        kind=kind,
        signals=signals,
        stale=is_stale,
        stale_count=baseline.stale_count,
        baseline_snapshot={
            "mean": baseline.mean,
            "stddev": baseline.stddev,
            "volume_mean": baseline.volume_mean,
            "volume_stddev": baseline.volume_stddev,
            "spread_mean": baseline.spread_mean,
            "spread_stddev": baseline.spread_stddev,
            "sample_count": baseline.sample_count,
        },
        drift=drift,
    )


def current_zscores(baseline: TickerBaseline) -> dict[str, float]:
    """Recompute price/volume/spread z-scores from the baseline's own
    last-known values, without touching the database.

    For showing "how anomalous does the most recent tick look" on page
    load, before the next real poll's WebSocket broadcast would
    otherwise be the only source of this.

    Slightly different from the z-score computed live in `check_anomaly`:
    that one compares an incoming point against the baseline BEFORE
    folding it in, whereas this compares the baseline's last point
    against its own current (already-updated) stats - a small
    self-referential difference that doesn't matter for a display/
    backfill purpose like this one.

    Parameters
    ----------
    baseline : TickerBaseline

    Returns
    -------
    dict of str to float
        Empty dict if there isn't enough baseline data yet.
    """
    if baseline.sample_count < 2 or baseline.last_price is None:
        return {}
    return {
        "price": abs(baseline.last_price - baseline.mean) / _effective_stddev(baseline.stddev, baseline.last_price),
        "volume": abs((baseline.last_volume or 0) - baseline.volume_mean)
        / _effective_stddev(baseline.volume_stddev, max(baseline.last_volume or 0, 1.0)),
        "spread": abs((baseline.last_spread or 0) - baseline.spread_mean)
        / _effective_stddev(baseline.spread_stddev, max(baseline.last_price, 1.0)),
    }


def synthetic_anomalous_sample(db: Session, ticker: str, zscore_threshold: float, kind: str = "price") -> dict:
    """Compute a value that would cross the anomaly threshold for a given
    signal, against the ticker's current baseline, without mutating it.

    Used by the manual test-trigger endpoint so a demo alert doesn't
    permanently skew real baseline stats with a synthetic data point -
    unlike `check_anomaly`, this never writes to `ticker_baseline`.
    "stale" is a multi-poll state rather than a single synthetic value,
    so it isn't supported here - it's exercised by the real poll cycle
    only.

    Parameters
    ----------
    db : sqlalchemy.orm.Session
    ticker : str
    zscore_threshold : float
        The synthetic value is sized to land one std dev past this.
    kind : {"price", "volume", "spread", "volatility", "afterhours_drift"}, optional
        Which signal to synthesize, by default "price".

    Returns
    -------
    dict
        `{"kind", "value", "z_score"}` on success, or
        (plus `previous_price` and `learning` for "afterhours_drift", whose value is a gap fraction)
        `{"error", "sample_count"}` if there isn't enough baseline data
        yet - callers use this to report real progress ("3/6 samples so
        far") instead of a flat "no baseline" message.
    """
    baseline = db.get(TickerBaseline, ticker)
    if baseline is None:
        return {"error": "no_baseline", "sample_count": 0}
    if baseline.sample_count <= 5:
        return {"error": "insufficient_samples", "sample_count": baseline.sample_count}

    if kind == "afterhours_drift":
        learning = baseline.gap_count < settings.afterhours_drift_min_sessions
        if learning:
            gap = 2 * settings.afterhours_drift_fallback_pct
            z_score = 0.0
        else:
            effective_stddev = _effective_stddev(baseline.gap_stddev, 1.0)
            gap = baseline.gap_mean + effective_stddev * (zscore_threshold + 1)
            z_score = abs(gap - baseline.gap_mean) / effective_stddev
        return {
            "kind": kind, "value": gap, "z_score": z_score, 
            "previous_price": baseline.last_price, "learning": learning
        }
    if kind == "volume":
        effective_stddev = _effective_stddev(baseline.volume_stddev, max(baseline.volume_mean, 1.0))
        synthetic_value = baseline.volume_mean + effective_stddev * (zscore_threshold + 1)
        z_score = abs(synthetic_value - baseline.volume_mean) / effective_stddev
    elif kind == "spread":
        effective_stddev = _effective_stddev(baseline.spread_stddev, max(baseline.mean, 1.0))
        synthetic_value = baseline.spread_mean + effective_stddev * (zscore_threshold + 1)
        z_score = abs(synthetic_value - baseline.spread_mean) / effective_stddev
    elif kind == "volatility":
        effective_stddev = _effective_stddev(baseline.delta_stddev, max(baseline.mean, 1.0))
        synthetic_value = baseline.delta_mean + effective_stddev * (zscore_threshold + 1)
        z_score = abs(synthetic_value - baseline.delta_mean) / effective_stddev
    else:
        effective_stddev = _effective_stddev(baseline.stddev, baseline.mean)
        synthetic_value = baseline.mean + effective_stddev * (zscore_threshold + 1)
        z_score = abs(synthetic_value - baseline.mean) / effective_stddev

    return {"kind": kind, "value": synthetic_value, "z_score": z_score}
