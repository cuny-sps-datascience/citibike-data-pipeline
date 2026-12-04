import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from forecast_storage import normalize_predictions, table_identifier


def test_forecast_key_keeps_exact_model_versions_and_rejects_conflicting_rows():
    forecast = pd.DataFrame({
        "station_id": ["001", "001"],
        "target_hour_utc": ["2026-10-23T13:00:00Z"] * 2,
        "issued_at_utc": ["2026-10-23T12:55:00Z"] * 2,
        "received_at_utc": ["2026-10-23T12:45:00", None],
        "model_name": ["team6", "team6"],
        "model_version": ["1", "2"],
        "predicted_departures": [1.5, 2.0],
    })
    duplicate = forecast.iloc[:1]
    rows = normalize_predictions(pd.concat([forecast, duplicate], ignore_index=True))
    assert rows.station_id.tolist() == ["001", "001"]
    assert rows.model_version.tolist() == ["1", "2"]
    assert rows.received_at_utc.iloc[0] == pd.Timestamp("2026-10-23T12:45:00Z")
    assert pd.isna(rows.received_at_utc.iloc[1])
    with pytest.raises(ValueError, match="received by the prediction issue time"):
        normalize_predictions(forecast.assign(received_at_utc="2026-10-23T12:56:00"))
    with pytest.raises(ValueError, match="conflicting saved rows"):
        normalize_predictions(pd.concat([
            forecast, duplicate.assign(predicted_departures=2.5),
        ], ignore_index=True))


def test_table_identifier_requires_a_qualified_identifier():
    assert table_identifier("workspace.citibike_3h.team6_forecasts") == (
        "`workspace`.`citibike_3h`.`team6_forecasts`"
    )
    with pytest.raises(ValueError, match="catalog.schema.table"):
        table_identifier("citibike_3h.team6_forecasts")
