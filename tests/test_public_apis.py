from ingestion import public_apis


class FakeResp:
    def __init__(self, payload):
        self.status_code = 200
        self.headers = {}
        self._payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self._payload


def test_load_unique_stations_deduplicates(tmp_path):
    d1 = tmp_path / "ingest_date=2026-11-01"
    d2 = tmp_path / "ingest_date=2026-11-02"
    d1.mkdir()
    d2.mkdir()
    (d1 / "src.csv").write_text("station_id,latitude,longitude\nSTN-1,-33.86,151.20\n")
    (d2 / "src.csv").write_text("station_id,latitude,longitude\nSTN-1,-33.86,151.20\nSTN-2,-37.81,144.96\n")

    stations = public_apis.load_unique_stations(tmp_path)
    assert [s["station_id"] for s in stations] == ["STN-1", "STN-2"]


def test_fetch_fx_flattens_rates(monkeypatch):
    monkeypatch.setattr(
        public_apis,
        "request_with_retry",
        lambda *a, **kw: FakeResp({"rates": {"2026-11-02": {"USD": 0.65, "INR": 55.1}}}),
    )
    rows = public_apis.fetch_fx(None, "2026-11-01", "2026-11-05")
    assert rows == [
        {"rate_date": "2026-11-02", "base_currency": "AUD", "currency": "INR", "rate": 55.1},
        {"rate_date": "2026-11-02", "base_currency": "AUD", "currency": "USD", "rate": 0.65},
    ]


def test_fetch_weather_preserves_station_id(monkeypatch):
    monkeypatch.setattr(
        public_apis,
        "request_with_retry",
        lambda *a, **kw: FakeResp({"hourly": {"time": ["2026-11-01T00:00"], "temperature_2m": [21.5]}}),
    )
    row = public_apis.fetch_weather(None, {"station_id": "STN-1", "latitude": -33.8, "longitude": 151.2}, "2026-11-01", "2026-11-05")
    assert row["station_id"] == "STN-1"
    assert row["hourly"]["temperature_2m"] == [21.5]
