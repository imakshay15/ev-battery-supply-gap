"""UN Comtrade adapter: India's monthly imports of HS 850760 (lithium-ion accumulators) and HS 8507
(all electric accumulators) by partner country.

Two documented endpoints:
  keyless preview  GET https://comtradeapi.un.org/public/v1/preview/C/M/HS?reporterCode=699&flowCode=M&cmdCode=..&period=YYYYMM
                   (limited: at most 500 records per call)
  with a key       GET https://comtradeapi.un.org/data/v1/get/C/M/HS?...   header Ocp-Apim-Subscription-Key
The key, if any, is read from SSM Parameter Store at run time. It is never stored in code,
environment files, Terraform state or Bronze metadata.

Comtrade publishes monthly data with a delay of several months, so the adapter asks for a
window of recent months and records which ones were empty. An empty month is not an error.
Unlike TradeStat, Comtrade rows carry quantity (qty, netWgt) where the reporter supplies it.
"""
from __future__ import annotations

from datetime import date
from urllib.parse import urlencode

from evsg.sources.base import FetchResult, HttpClient, Payload, SourceError, parse_json

HOST = "comtradeapi.un.org"
PREVIEW_URL = f"https://{HOST}/public/v1/preview/C/M/HS"
DATA_URL = f"https://{HOST}/data/v1/get/C/M/HS"
INDIA = "699"
DEFAULT_HS = ["850760", "8507"]


def recent_periods(run_date: str, months_back_start: int = 3, count: int = 6) -> list[str]:
    """YYYYMM strings for `count` months ending `months_back_start` months before run_date."""
    d = date.fromisoformat(run_date)
    y, m = d.year, d.month
    out = []
    for back in range(months_back_start, months_back_start + count):
        yy, mm = y, m - back
        while mm <= 0:
            yy, mm = yy - 1, mm + 12
        out.append(f"{yy:04d}{mm:02d}")
    return sorted(out)


class ComtradeAdapter:
    name = "comtrade"

    def __init__(self, hs_codes: list[str] | None = None, api_key: str | None = None, periods: list[str] | None = None):
        self.hs_codes = hs_codes or DEFAULT_HS
        self.api_key = api_key
        self.periods = periods

    def fetch(self, client: HttpClient, run_date: str) -> FetchResult:
        client.min_interval_s.setdefault(HOST, 1.2)
        mode = "keyed" if self.api_key else "preview"
        result = FetchResult(source=self.name, provenance="real_public",
                             licence="UN Comtrade data; subject to UN Comtrade terms of use. "
                                     f"Access mode: {mode}{' (max 500 records per call)' if mode == 'preview' else ''}.")
        periods = self.periods or recent_periods(run_date)
        for hs in self.hs_codes:
            for period in periods:
                params = {"reporterCode": INDIA, "flowCode": "M", "cmdCode": hs, "period": period,
                          "includeDesc": "true"}
                url = DATA_URL if self.api_key else PREVIEW_URL
                headers = {"Ocp-Apim-Subscription-Key": self.api_key} if self.api_key else None
                body, _ = client.get(url, params, headers=headers)
                n = validate(body)
                # The recorded URL never contains the key (it travels in a header).
                result.payloads.append(Payload(name=f"hs={hs}/period={period}/{mode}.json", body=body,
                                               url=f"{url}?{urlencode(params)}", record_count=n))
                if n == 0:
                    result.warnings.append(f"no rows for HS {hs} period {period} (not yet published?)")
                if mode == "preview" and n >= 500:
                    result.warnings.append(f"HS {hs} period {period}: 500-row preview limit reached, data may be truncated")
        return result


def validate(body: bytes) -> int:
    doc = parse_json(body, "comtrade")
    if not isinstance(doc, dict):
        raise SourceError("comtrade: expected a JSON object")
    if doc.get("error"):
        raise SourceError(f"comtrade: API error: {doc['error']}")
    data = doc.get("data")
    if data is None:
        return 0
    if not isinstance(data, list):
        raise SourceError("comtrade: 'data' is not a list")
    for row in data:
        if not isinstance(row, dict) or "partnerCode" not in row or "primaryValue" not in row:
            raise SourceError("comtrade: a row lacks partnerCode or primaryValue")
    return len(data)
