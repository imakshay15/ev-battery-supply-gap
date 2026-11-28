"""Open-Meteo forecast API adapter: daily rainfall, temperature and wind for plants and ports.

Interface: GET https://api.open-meteo.com/v1/forecast?latitude=..&longitude=..&daily=..&timezone=Asia/Kolkata
No API key for the free tier. Terms: non-commercial use only, fewer than 10,000 calls a day,
data under CC BY 4.0 (attribution required). A commercial deployment needs a paid plan.
This adapter makes one call per location per run (5 calls a day by default).
"""
from __future__ import annotations

from urllib.parse import urlencode

from evsg.sources.base import FetchResult, HttpClient, Payload, SourceError, parse_json

HOST = "api.open-meteo.com"
URL = f"https://{HOST}/v1/forecast"
DAILY_VARS = ["precipitation_sum", "temperature_2m_max", "temperature_2m_min", "wind_speed_10m_max",
              "wind_gusts_10m_max", "weather_code"]

# Plants used in the demo scenarios and the main container ports for them (approximate centres).
LOCATIONS: dict[str, tuple[float, float]] = {
    "Pune": (18.5204, 73.8567),
    "Chennai": (13.0827, 80.2707),
    "Bengaluru": (12.9716, 77.5946),
    "JNPT": (18.9490, 72.9512),       # Jawaharlal Nehru Port (Nhava Sheva), serves Pune and Mumbai
    "Mundra": (22.7396, 69.7029),
}


class OpenMeteoAdapter:
    name = "open_meteo"

    def __init__(self, locations: dict[str, tuple[float, float]] | None = None, forecast_days: int = 7, past_days: int = 1):
        self.locations = locations or LOCATIONS
        self.forecast_days, self.past_days = forecast_days, past_days

    def fetch(self, client: HttpClient, run_date: str) -> FetchResult:
        client.min_interval_s.setdefault(HOST, 0.2)
        result = FetchResult(source=self.name, provenance="real_public",
                             licence="Open-Meteo free API, non-commercial use, data CC BY 4.0 (attribution: Open-Meteo.com).")
        for loc, (lat, lon) in self.locations.items():
            params = {"latitude": lat, "longitude": lon, "daily": ",".join(DAILY_VARS), "timezone": "Asia/Kolkata",
                      "forecast_days": self.forecast_days, "past_days": self.past_days}
            body, _ = client.get(URL, params)
            n = validate(body)
            result.payloads.append(Payload(name=f"location={loc}/forecast.json", body=body,
                                           url=f"{URL}?{urlencode(params)}", record_count=n))
        return result


def validate(body: bytes) -> int:
    doc = parse_json(body, "open_meteo")
    if not isinstance(doc, dict):
        raise SourceError("open_meteo: expected a JSON object")
    if doc.get("error"):
        raise SourceError(f"open_meteo: API error: {doc.get('reason')}")
    daily = doc.get("daily")
    if not isinstance(daily, dict) or not isinstance(daily.get("time"), list):
        raise SourceError("open_meteo: 'daily.time' missing")
    n = len(daily["time"])
    for var in DAILY_VARS:
        if var not in daily or len(daily[var]) != n:
            raise SourceError(f"open_meteo: daily '{var}' missing or wrong length")
    return n
