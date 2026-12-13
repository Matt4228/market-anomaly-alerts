from app.detector import AnomalyResult
from app.scheduler import _build_message


def _drift_result(z, kind="afterhours_drift", signals=None):
    if signals is None:
        signals = {} if z is None else {"afterhours_drift": z}
    return AnomalyResult(
        is_anomaly=True,
        z_score=z or 0.0,
        kind=kind,
        signals=signals,
        drift={"gap_pct": 0.024, "previous_price": 182.10, "z": z, "learning": z is None},
    )


def test_learned_drift_message():
    msg = _build_message("AAPL", _drift_result(3.6), 186.47, 1000.0, 0.1, 3.0)
    assert msg == "AAPL opened 2.4% from the last close ($182.10 -> $186.47), unusual for this ticker (z = 3.6)"


def test_learning_drift_message():
    msg = _build_message("AAPL", _drift_result(None), 186.47, 1000.0, 0.1, 3.0)
    assert msg == (
        "AAPL opened 2.4% from the last close ($182.10 -> $186.47), "
        "over the 2% threshold while it learns this ticker's normal overnight move"
    )


def test_drift_joined_with_volume():
    result = _drift_result(3.6, kind="afterhours_drift+volume", signals={"afterhours_drift": 3.6, "volume": 4.0})
    msg = _build_message("AAPL", result, 186.47, 5000.0, 0.1, 3.0)
    assert "opened 2.4%" in msg
    assert "volume spiked 4.0 std devs" in msg