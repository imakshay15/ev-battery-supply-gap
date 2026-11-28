"""Source adapters, HTTP client behaviour, idempotent Bronze writes and the Lambda handler.

No live API is called: responses come from format fixtures (tests/fixtures/README.md).
S3 is simulated with moto, including the If-None-Match conditional write.
"""
import io
import json
import urllib.error
from datetime import datetime, timezone
from email.message import Message
from pathlib import Path

import pytest

from evsg.sources import comtrade, gdelt, open_meteo
from evsg.sources.base import DeadlineExceeded, HttpClient, SourceError
from evsg.sources.files import load_files
from evsg.sources.ingest import ingest_sources, manifest_key
from evsg.sources.sink import LocalSink, S3Sink

FIX = Path(__file__).parent / "fixtures"
GDELT = (FIX / "gdelt_artlist.json").read_bytes()
METEO = (FIX / "open_meteo_forecast.json").read_bytes()
COMTRADE = (FIX / "comtrade_preview.json").read_bytes()


class Resp(io.BytesIO):
    def __init__(self, body, ctype="application/json"):
        super().__init__(body)
        self.headers = {"Content-Type": ctype}

    def __enter__(self): return self
    def __exit__(self, *a): return False


class FakeClock:
    def __init__(self): self.t, self.slept = 0.0, []
    def now(self): return self.t
    def sleep(self, s): self.slept.append(s); self.t += s


def http_error(code, retry_after=None):
    h = Message()
    if retry_after is not None:
        h["Retry-After"] = str(retry_after)
    return urllib.error.HTTPError("https://x", code, "err", h, None)


def router(mapping):
    """opener that answers by host; a list value is consumed one item per call."""
    calls = []

    def opener(req, timeout):
        calls.append(req.full_url)
        for host, answer in mapping.items():
            if host in req.full_url:
                item = answer.pop(0) if isinstance(answer, list) else answer
                if isinstance(item, Exception):
                    raise item
                return Resp(item)
        raise urllib.error.URLError("no route")
    opener.calls = calls
    return opener


# ---------------------------------------------------------------- shape checks
def test_validators_accept_documented_shapes():
    assert gdelt.validate(GDELT) == 3
    assert gdelt.validate(b"{}") == 0            # GDELT returns {} when nothing matches
    assert open_meteo.validate(METEO) == 3
    assert comtrade.validate(COMTRADE) == 2
    assert comtrade.validate(b'{"count":0,"data":[],"error":""}') == 0


@pytest.mark.parametrize("mod,body", [
    (gdelt, b"Your search contained an error"),                      # text error with HTTP 200
    (gdelt, b'{"articles": [{"title": "no url"}]}'),
    (open_meteo, b'{"error": true, "reason": "Latitude must be in range"}'),
    (open_meteo, b'{"daily": {"time": ["2026-11-27"], "precipitation_sum": []}}'),
    (comtrade, b'{"error": "Invalid subscription key"}'),
    (comtrade, b'{"data": [{"partnerCode": 156}]}'),
])
def test_validators_reject_bad_shapes(mod, body):
    with pytest.raises(SourceError):
        mod.validate(body)


def test_comtrade_periods_window():
    assert comtrade.recent_periods("2026-11-28", 3, 3) == ["202606", "202607", "202608"]
    assert comtrade.recent_periods("2026-02-10", 3, 2) == ["202510", "202511"]


# ---------------------------------------------------------------- HTTP client
def test_client_retries_429_using_retry_after_and_rate_limits_per_host():
    clock = FakeClock()
    opener = router({"api.gdeltproject.org": [http_error(429, 7), GDELT, GDELT]})
    c = HttpClient(retries=2, opener=opener, clock=clock, min_interval_s={"api.gdeltproject.org": 5.5})
    c.get("https://api.gdeltproject.org/api/v2/doc/doc", {"query": "a"})
    c.get("https://api.gdeltproject.org/api/v2/doc/doc", {"query": "b"})
    assert len(opener.calls) == 3
    assert 7 in clock.slept                       # honoured Retry-After
    assert any(abs(s - 5.5) < 1e-9 for s in clock.slept)  # waited for the per-host gap


def test_client_gives_up_on_4xx_without_retry():
    opener = router({"x.org": [http_error(404)]})
    with pytest.raises(SourceError, match="HTTP 404"):
        HttpClient(opener=opener, clock=FakeClock()).get("https://x.org/a")
    assert len(opener.calls) == 1


def test_client_stops_before_the_deadline():
    clock = FakeClock()
    opener = router({"x.org": [http_error(503), http_error(503), b"{}"]})
    c = HttpClient(retries=3, backoff_s=30, timeout_s=10, deadline_s=40, opener=opener, clock=clock)
    with pytest.raises(DeadlineExceeded):
        c.get("https://x.org/a")


# ---------------------------------------------------------------- ingest orchestration
def _client(mapping):
    return HttpClient(opener=router(mapping), clock=FakeClock())


def test_ingest_writes_payloads_then_manifest_and_is_idempotent(tmp_path):
    sink = LocalSink(tmp_path)
    adapters = [open_meteo.OpenMeteoAdapter(locations={"Pune": (18.5, 73.8)})]
    s1 = ingest_sources(adapters, sink, _client({"open-meteo": METEO}), "2026-11-28", "sched-1")
    assert s1["open_meteo"]["status"] == "complete" and s1["open_meteo"]["records"] == 3
    payload = tmp_path / "bronze/open_meteo/ingest_date=2026-11-28/run_id=sched-1/location=Pune/forecast.json"
    assert payload.read_bytes() == METEO                       # stored unchanged
    m = json.loads((tmp_path / manifest_key("open_meteo", "2026-11-28", "sched-1")).read_text())
    assert m["provenance"] == "real_public" and m["objects"][0]["sha256"] and "CC BY 4.0" in m["licence"]
    # same run again: skipped, nothing fetched, nothing overwritten
    opener = router({"open-meteo": METEO})
    s2 = ingest_sources(adapters, sink, HttpClient(opener=opener, clock=FakeClock()), "2026-11-28", "sched-1")
    assert s2["open_meteo"]["status"] == "skipped_already_complete" and opener.calls == []


def test_one_failing_source_does_not_stop_the_others_and_retry_redoes_only_it(tmp_path):
    sink = LocalSink(tmp_path)
    adapters = [gdelt.GdeltDocAdapter(queries={"q": "strike"}), open_meteo.OpenMeteoAdapter(locations={"Pune": (1, 2)})]
    s1 = ingest_sources(adapters, sink, _client({"gdeltproject": [b"not json"], "open-meteo": METEO}), "2026-11-28", "r1")
    assert s1["gdelt_doc"]["status"] == "failed" and s1["open_meteo"]["status"] == "complete"
    assert (tmp_path / manifest_key("gdelt_doc", "2026-11-28", "r1", error=True)).exists()
    assert not (tmp_path / manifest_key("gdelt_doc", "2026-11-28", "r1")).exists()
    opener = router({"gdeltproject": [GDELT]})
    s2 = ingest_sources(adapters, sink, HttpClient(opener=opener, clock=FakeClock()), "2026-11-28", "r1")
    assert s2["gdelt_doc"]["status"] == "complete" and s2["open_meteo"]["status"] == "skipped_already_complete"
    assert len(opener.calls) == 1


def test_comtrade_key_travels_in_a_header_never_in_stored_metadata(tmp_path):
    seen = {}

    def opener(req, timeout):
        seen["header"] = req.get_header("Ocp-apim-subscription-key")
        seen["url"] = req.full_url
        return Resp(COMTRADE)
    sink = LocalSink(tmp_path)
    ad = comtrade.ComtradeAdapter(hs_codes=["850760"], api_key="SECRET-KEY-123", periods=["202606"])
    ingest_sources([ad], sink, HttpClient(opener=opener, clock=FakeClock()), "2026-11-28", "m1")
    assert seen["header"] == "SECRET-KEY-123" and "SECRET" not in seen["url"] and "/data/v1/get/" in seen["url"]
    for f in tmp_path.rglob("*"):
        if f.is_file():
            assert b"SECRET-KEY-123" not in f.read_bytes()


def test_static_file_load_is_idempotent_and_content_addressed(tmp_path):
    src = tmp_path / "src"
    (src / "vahan").mkdir(parents=True)
    (src / "tradestat").mkdir()
    (src / "MANIFEST.sha256").write_text("x")
    (src / "vahan" / "a.xlsx").write_bytes(b"A")
    (src / "tradestat" / "b.xlsx").write_bytes(b"B")
    sink = LocalSink(tmp_path / "lake")
    r1 = load_files(sink, "public", src, "2026-11-28")
    assert r1["status"] == "loaded" and r1["files"] == 3
    assert load_files(sink, "public", src, "2026-11-29")["status"] == "already_loaded"
    (src / "vahan" / "a.xlsx").write_bytes(b"A2")
    r3 = load_files(sink, "public", src, "2026-11-29")
    assert r3["status"] == "loaded" and r3["run_id"] != r1["run_id"]


# ---------------------------------------------------------------- S3 + Lambda handler (moto)
@pytest.fixture
def s3(monkeypatch):
    moto = pytest.importorskip("moto")
    import boto3
    monkeypatch.setenv("AWS_DEFAULT_REGION", "ap-south-1")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")       # moto only; never real keys
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    with moto.mock_aws():
        client = boto3.client("s3", region_name="ap-south-1")
        client.create_bucket(Bucket="lake", CreateBucketConfiguration={"LocationConstraint": "ap-south-1"})
        yield client


def test_s3_sink_never_overwrites(s3):
    sink = S3Sink("lake", client=s3)
    assert sink.put_if_absent("bronze/x/a.json", b"one") == "written"
    assert sink.put_if_absent("bronze/x/a.json", b"two") == "exists"
    assert s3.get_object(Bucket="lake", Key="bronze/x/a.json")["Body"].read() == b"one"
    assert sink.exists("bronze/x/a.json") and not sink.exists("bronze/x/b.json")


class Ctx:
    def get_remaining_time_in_millis(self): return 120_000


class FakeSSM:
    def __init__(self, fail=None): self.fail, self.sent = fail, []

    def send_command(self, **kw):
        if self.fail:
            raise RuntimeError(self.fail)
        self.sent.append(kw)
        return {"Command": {"CommandId": "cmd-1"}}

    def get_parameter(self, **kw):
        raise RuntimeError("ParameterNotFound")


def test_lambda_ingests_to_s3_with_stable_run_id_and_triggers_pipeline(s3, monkeypatch):
    from evsg.sources.lambda_handler import lambda_handler
    monkeypatch.setenv("LAKE_BUCKET", "lake")
    monkeypatch.setenv("PIPELINE_TRIGGER", "ssm")
    monkeypatch.setenv("PIPELINE_INSTANCE_ID", "i-0123")
    monkeypatch.setenv("PIPELINE_DOCUMENT", "evsg-run-pipeline")
    ssm = FakeSSM()
    event = {"sources": ["open_meteo", "gdelt_doc"], "scheduled_time": "2026-11-28T01:00:00Z"}
    opener = router({"open-meteo": METEO, "gdeltproject": GDELT})
    r = lambda_handler(event, Ctx(), s3_client=s3, ssm_client=ssm, opener=opener)
    assert r["run_id"] == "sched-20261128T010000Z" and r["ingest_date"] == "2026-11-28"
    assert r["sources"]["open_meteo"]["objects"] == 5 and r["sources"]["gdelt_doc"]["objects"] == 3
    assert r["pipeline_trigger"] == {"status": "sent", "command_id": "cmd-1"}
    assert ssm.sent[0]["InstanceIds"] == ["i-0123"] and ssm.sent[0]["Parameters"] == {"runId": ["sched-20261128T010000Z"]}
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket="lake")["Contents"]]
    assert "metadata/manifests/gdelt_doc/ingest_date=2026-11-28/run_id=sched-20261128T010000Z.json" in keys
    # A retry of the same scheduled run writes nothing new and does not trigger the pipeline again.
    r2 = lambda_handler(event, Ctx(), s3_client=s3, ssm_client=ssm, opener=router({}))
    assert all(v["status"] == "skipped_already_complete" for v in r2["sources"].values())
    assert r2["pipeline_trigger"]["status"] == "not_needed" and len(ssm.sent) == 1


def test_lambda_reports_stopped_instance_as_skipped_and_raises_on_source_failure(s3, monkeypatch):
    from evsg.sources.lambda_handler import IngestFailed, lambda_handler
    monkeypatch.setenv("LAKE_BUCKET", "lake")
    monkeypatch.setenv("PIPELINE_TRIGGER", "ssm")
    monkeypatch.setenv("PIPELINE_INSTANCE_ID", "i-0123")
    monkeypatch.setenv("PIPELINE_DOCUMENT", "doc")
    ok = lambda_handler({"sources": ["open_meteo"], "run_id": "t1"}, Ctx(), s3_client=s3,
                        ssm_client=FakeSSM(fail="InvalidInstanceId: instance not in a valid state"),
                        opener=router({"open-meteo": METEO}))
    assert ok["pipeline_trigger"]["status"] == "skipped_instance_not_running"
    with pytest.raises(IngestFailed, match="gdelt_doc"):
        lambda_handler({"sources": ["gdelt_doc", "open_meteo"], "run_id": "t2"}, Ctx(), s3_client=s3,
                       ssm_client=FakeSSM(), opener=router({"gdeltproject": [b"<html>busy</html>"] * 5, "open-meteo": METEO}))
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket="lake")["Contents"]]
    assert any(k.endswith("run_id=t2.error.json") and "gdelt_doc" in k for k in keys)
    assert any(k.endswith("run_id=t2.json") and "open_meteo" in k for k in keys)  # the other source still landed


def test_lambda_rejects_unknown_source(s3, monkeypatch):
    from evsg.sources.lambda_handler import lambda_handler
    monkeypatch.setenv("LAKE_BUCKET", "lake")
    with pytest.raises(ValueError, match="unknown source"):
        lambda_handler({"sources": ["twitter"]}, Ctx(), s3_client=s3, ssm_client=FakeSSM())


def test_run_identity_ignores_unsubstituted_placeholder():
    from evsg.sources.lambda_handler import run_identity
    now = datetime(2026, 11, 28, 5, 0, tzinfo=timezone.utc)
    d, r = run_identity({"scheduled_time": "<aws.scheduler.scheduled-time>"}, now)
    assert d == "2026-11-28" and r.startswith("adhoc-20261128T050000Z")
    assert run_identity({"run_id": "a b/c"}, now)[1] == "a-b-c"
