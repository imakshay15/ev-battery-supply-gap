"""GDELT DOC 2.0 API adapter: recent news articles that may signal supply-chain disruption.

Interface (checked against the GDELT announcement of the DOC 2.0 API):
  GET https://api.gdeltproject.org/api/v2/doc/doc
      ?query=<terms and operators>&mode=artlist&format=json&maxrecords<=250&timespan=<n>d&sort=DateDesc
No API key. GDELT answers HTTP 429 when called faster than about one request every 5 seconds,
so the client waits at least 5.5 seconds between calls to this host.

The adapter does not classify anything. It stores the raw JSON per query. The rule-based
classifier runs later in Spark (job 06) so a better classifier can re-process old Bronze data.
"""
from __future__ import annotations

from urllib.parse import urlencode

from evsg.sources.base import FetchResult, HttpClient, Payload, SourceError, parse_json

HOST = "api.gdeltproject.org"
URL = f"https://{HOST}/api/v2/doc/doc"
MIN_INTERVAL_S = 5.5

# One OR-group per query: GDELT does not allow nested OR groups. Keep the list short; each
# query costs one request and at least 5.5 seconds.
DEFAULT_QUERIES: dict[str, str] = {
    "india_logistics": '(strike OR "port congestion" OR blockade OR bandh OR "truckers strike") sourcecountry:india sourcelang:english',
    "india_weather": '(flood OR cyclone OR waterlogging OR "heavy rain") sourcecountry:india sourcelang:english',
    "battery_supply": '("battery supply" OR "lithium supply" OR "cell shortage" OR "battery import") sourcelang:english',
}


class GdeltDocAdapter:
    name = "gdelt_doc"

    def __init__(self, queries: dict[str, str] | None = None, timespan: str = "1d", max_records: int = 75):
        if not 1 <= max_records <= 250:
            raise ValueError("GDELT maxrecords must be between 1 and 250.")
        self.queries = queries or DEFAULT_QUERIES
        self.timespan, self.max_records = timespan, max_records

    def fetch(self, client: HttpClient, run_date: str) -> FetchResult:
        client.min_interval_s.setdefault(HOST, MIN_INTERVAL_S)
        result = FetchResult(source=self.name, provenance="real_public",
                             licence="GDELT Project open data; cite the GDELT Project as the source.")
        for qid, query in self.queries.items():
            params = {"query": query, "mode": "artlist", "format": "json", "maxrecords": self.max_records,
                      "timespan": self.timespan, "sort": "DateDesc"}
            body, _ = client.get(URL, params)
            n = validate(body)
            result.payloads.append(Payload(name=f"query={qid}/artlist.json", body=body,
                                           url=f"{URL}?{urlencode(params)}", record_count=n))
            if n == 0:
                result.warnings.append(f"query {qid} returned no articles for timespan {self.timespan}")
        return result


def validate(body: bytes) -> int:
    """Shape check. GDELT returns `{}` when nothing matches, and `{"articles": [...]}` otherwise.
    Each article needs url, title and seendate (format YYYYMMDDTHHMMSSZ)."""
    doc = parse_json(body, "gdelt")
    if not isinstance(doc, dict):
        raise SourceError("gdelt: expected a JSON object")
    articles = doc.get("articles", [])
    if not isinstance(articles, list):
        raise SourceError("gdelt: 'articles' is not a list")
    for a in articles:
        if not isinstance(a, dict) or not a.get("url") or "title" not in a or not a.get("seendate"):
            raise SourceError("gdelt: an article lacks url, title or seendate")
    return len(articles)
