"""UN_TRADE integration: staging (allow-list, secret scan, procurement rebuild), the Kafka stream with fake
clients, the Spark port of the notebooks, and one full host run against moto S3 + Glue."""
import csv
import gzip
import io
import json
import re
import zipfile
from pathlib import Path

import pytest

from evsg.untrade import prepare as prep
from evsg.untrade.spark_job import snake
from evsg.untrade.stream import EndWatcher, consume_run, publish_rows

ROOT = "UN_TRADE_BIG_DATA_/"
FAKE_KEY = "AK" + "IA" + "ABCDEFGHIJKLMNOP"   # built at run time so no key-shaped literal is in the repo


def _csv(header, rows):
    s = io.StringIO()
    w = csv.writer(s)
    w.writerow(header)
    w.writerows(rows)
    return s.getvalue()


def _payload(i):
    return {"shipment_id": f"SHP-{i:09d}", "supplier_id": "SUP019", "weight_kg": "2985.83", "unit_count": "781",
            "arrival_date": "2025-01-23", "departure_date": "2025-01-14", "award_date": "2024-06-05",
            "declared_value_usd": "77819.8", "fiscal_year": "2024", "single_source_flag": "N",
            "china_plus_one_flag": "Y", "synthetic_record_flag": "TRUE", "record_created_at": "2026-09-07T00:00:00Z"}


COMTRADE_HEADER = ["typeCode", "freqCode", "refPeriodId", "refYear", "refMonth", "period", "reporterCode", "reporterISO",
                   "partnerCode", "partner2ISO", "cmdCode", "qty", "netWgt", "isLeaf", "primaryValue", "isAggregate"]


def make_project_zip(path: Path, secret_in_data: bool = False) -> Path:
    with zipfile.ZipFile(path, "w") as z:
        z.writestr(ROOT + "TradeData_9_19_2026_1_54_9.csv", _csv(COMTRADE_HEADER, [
            ["C", "M", "20250801", "2025", "8", "202508", "20", "AND", "0", "W00", "0851", "10", "2.5", "true", "100.5", "false"],
            ["C", "M", "20250801", "2025", "8", "202508", "20", "AND", "0", "W00", "0851", "10", "2.5", "true", "100.5", "false"],
            ["C", "M", "20250801", "2025", "8", "202508", "36", "AUS", "156", "W00", "8507", "", "7", "false", "9", "true"]])
                   .encode() + "C,M,20250801,2025,8,202508,384,CIV,0,W00,8507,,1,true,2,false\n".replace("CIV", "C\xf4te").encode("cp1252"))
        z.writestr(ROOT + "TradeData.json", json.dumps([{"typeCode": "C"}]))
        z.writestr(ROOT + "data/processed_government/ev_registrations_2024.csv",
                   _csv(["year", "maker", "rto", "registrations"], [["2024", " TATA ", "MH01", "12"], ["2024", "MG", "", "3"]]))
        z.writestr(ROOT + "data/processed_government/ev_registrations_2025.csv",
                   _csv(["year", "maker", "rto", "registrations"], [["2025", "TATA", "MH01", "20"]]))
        z.writestr(ROOT + "data/processed_government/tradestat_TradeStat1.csv",
                   _csv(["sno", "country", "value_prev_musd", "value_latest_musd", "value_growth_pct", "qty_prev",
                         "qty_latest", "qty_growth_pct"], [["1", "CHINA P RP", "10.5", "12", "14.2", "", "", ""]]))
        z.writestr(ROOT + "data/government/TradeStat1.xlsx", b"PK\x03\x04 not really a workbook")
        inv = [["2025-01-01", f"P{i}", "BAT", "10", "2", "1", "5", "6", "-3" if i == 0 else "8", "1.5", "True" if i else "False"]
               for i in range(3)]
        inv.append(inv[1])  # exact duplicate
        z.writestr(ROOT + "data/synthetic/inventory_snapshot.csv", _csv(
            ["snapshot_date", "plant_id", "product_id", "on_hand_units", "reserved_units", "in_transit_units",
             "safety_stock_units", "reorder_point_units", "available_units", "inventory_coverage_days", "stockout_flag"], inv))
        z.writestr(ROOT + "data/synthetic/production_plan.csv", _csv(
            ["date", "plant_id", "vehicle_model", "planned_production_units", "actual_production_units", "production_status"],
            [["2025-01-01", "P1", "EV1", "10", "12", "over"], ["2025-01-02", "P1", "EV1", "10", "9", "ok"]]))
        z.writestr(ROOT + "data/synthetic/shipment_events.csv", _csv(
            ["shipment_id", "supplier_id", "quantity_units", "shipment_date", "logistics_cost_inr"],
            [["S1", "SUP1", "5", "2025-01-01", "10.5"], ["S2", "SUP1", "0", "2025-01-02", FAKE_KEY if secret_in_data else "1"]]))
        z.writestr(ROOT + "data/synthetic/bill_of_materials.csv", _csv(
            ["vehicle_model", "product_id", "component_code", "quantity_per_vehicle", "criticality_score"], [["EV1", "BAT", "C1", "1", "0.9"]]))
        events = []
        for i in [1, 2, 3, 2, 4]:   # row 2 replayed
            events.append({"event_id": f"e{i}", "event_type": "procurement", "row_number": i, "payload": _payload(i)})
        z.writestr(ROOT + "output/procurement_batch_00001_x.jsonl", "\n".join(json.dumps(e) for e in events[:3]) + "\n")
        z.writestr(ROOT + "output/procurement_batch_00002_x.jsonl", "\n".join(json.dumps(e) for e in events[3:]) + "\n\n")
        # never staged
        z.writestr(ROOT + ".env", f"AWS_ACCESS_KEY_ID={FAKE_KEY}\n")
        z.writestr(ROOT + "api_news", "0123456789abcdef")
        z.writestr(ROOT + "running_kafka_ec2_news_ingest.md", "token sk-abcdefghijklmnopqrstuvwxyz\n")
        z.writestr(ROOT + ".venv/lib/x.py", "")
        z.writestr("__MACOSX/" + ROOT + "._TradeData.json", "")
        z.writestr(ROOT + "lambda_ingest_un_trade.py", "print('code')")
    return path


def test_prepare_stages_only_allow_listed_data(tmp_path):
    out = tmp_path / "upload"
    m = prep.prepare(make_project_zip(tmp_path / "p.zip"), out)
    keys = sorted(f["key"] for f in m["files"])
    assert keys == ["comtrade_bulk/TradeData_9_19_2026_1_54_9.csv.gz", "comtrade_json/TradeData.json.gz",
                    "government/processed/ev_registrations_2024.csv.gz", "government/processed/ev_registrations_2025.csv.gz",
                    "government/processed/tradestat_TradeStat1.csv.gz", "government/raw/TradeStat1.xlsx",
                    "procurement/procurement_source.csv.gz", "procurement_history/kafka_output_jsonl.tar.gz",
                    "synthetic/bill_of_materials.csv.gz", "synthetic/inventory_snapshot.csv.gz",
                    "synthetic/production_plan.csv.gz", "synthetic/shipment_events.csv.gz"]
    on_disk = sorted(str(p.relative_to(out)) for p in out.rglob("*") if p.is_file())
    assert on_disk == sorted(keys + ["_manifest.json"])
    blob = b"".join(gzip.decompress(p.read_bytes()) if p.suffix == ".gz" else p.read_bytes() for p in out.rglob("*") if p.is_file())
    assert b"AKIA" not in blob and b"sk-abc" not in blob
    assert {".env", "api_news", "running_kafka_ec2_news_ingest.md", "lambda_ingest_un_trade.py", ".venv/"} <= set(m["not_staged"])
    assert m["procurement_rebuild"]["rows_written"] == 4 and m["procurement_rebuild"]["replayed_events_dropped"] == 1
    with gzip.open(out / "procurement/procurement_source.csv.gz", "rt") as fh:
        rows = list(csv.DictReader(fh))
    assert [r["source_row_number"] for r in rows] == ["1", "2", "3", "4"]
    f = {x["key"]: x for x in m["files"]}
    assert f["comtrade_bulk/TradeData_9_19_2026_1_54_9.csv.gz"]["rows"] == 4
    assert f["comtrade_bulk/TradeData_9_19_2026_1_54_9.csv.gz"]["lines_converted_to_utf8"] == 1
    assert "C\u00f4te" in gzip.decompress((out / "comtrade_bulk/TradeData_9_19_2026_1_54_9.csv.gz").read_bytes()).decode("utf-8")
    assert f["synthetic/inventory_snapshot.csv.gz"]["origin"].startswith("SYNTHETIC")
    with pytest.raises(SystemExit):
        prep.prepare(tmp_path / "p.zip", out)       # never overwrites


def test_prepare_stops_on_a_credential_in_data(tmp_path):
    with pytest.raises(prep.SecretFound) as e:
        prep.prepare(make_project_zip(tmp_path / "p.zip", secret_in_data=True), tmp_path / "upload")
    assert FAKE_KEY not in str(e.value)
    assert not (tmp_path / "upload").exists()


def test_unique_snake_names_keep_api_columns_apart():
    from evsg.untrade.spark_job import unique_snake
    m = unique_snake(["cmdCode", "partnerISO", "partner_iso", "period", "primaryValue"])
    assert m == {"partner_iso": "partner_iso", "period": "period", "cmdCode": "cmd_code",
                 "partnerISO": "partner_iso_api", "primaryValue": "primary_value"}


def test_snake_case_names():
    assert [snake(c) for c in ["typeCode", "partner2ISO", "cifvalue", "isNetWgtEstimated", "refPeriodId", "motDesc"]] == \
        ["type_code", "partner2_iso", "cifvalue", "is_net_wgt_estimated", "ref_period_id", "mot_desc"]


# --------------------------------------------------------------------------- stream with fake Kafka clients
class FakeBroker:
    """Producer + consumer over in-memory partitions (key hash -> partition)."""

    def __init__(self, partitions=3):
        self.parts = [[] for _ in range(partitions)]
        self.cursor = [0] * partitions
        self.commits = 0

    def produce(self, topic, value=None, key=None, partition=None, callback=None):
        p = partition if partition is not None else hash(key) % len(self.parts)
        self.parts[p].append(value)
        if callback:
            callback(None, None)

    def poll(self, timeout=0):
        for p, msgs in enumerate(self.parts):
            if self.cursor[p] < len(msgs):
                off = self.cursor[p]
                self.cursor[p] += 1
                return FakeMsg(msgs[off], p, off)
        return None

    def commit(self, asynchronous=False):
        self.commits += 1


class FakeProducer:
    def __init__(self, broker):
        self.b = broker

    def produce(self, *a, **kw):
        self.b.produce(*a, **kw)

    def poll(self, timeout=0):
        return 0

    def flush(self):
        pass


class FakeMsg:
    def __init__(self, v, p, o):
        self.v, self.p, self.o = v, p, o

    def value(self): return self.v
    def partition(self): return self.p
    def offset(self): return self.o
    def topic(self): return "untrade.procurement.events"
    def error(self): return None


def test_stream_round_trip_writes_gzip_objects_and_stops_on_end_markers(tmp_path):
    from evsg.sources.sink import LocalSink
    b = FakeBroker()
    rows = [{"source_row_number": str(i), **_payload(i)} for i in range(1, 1001)]
    assert publish_rows(FakeProducer(b), "t", rows, "r1", 3)["sent"] == 1000
    stats = consume_run(b, LocalSink(tmp_path), "r1", 3, max_batch=300, today=lambda: "2026-12-06")
    assert stats["complete"] and stats["written_events"] == 1000 and stats["end_markers_for_run"] == [0, 1, 2]
    objs = sorted(tmp_path.rglob("*.jsonl.gz"))
    assert objs and all("bronze/untrade/procurement_stream/run_id=r1/ingest_date=2026-12-06/" in str(o) for o in objs)
    events = [json.loads(line) for o in objs for line in gzip.decompress(o.read_bytes()).splitlines()]
    assert len({e["event_id"] for e in events}) == 1000 and {e["event_type"] for e in events} == {"procurement_shipment"}
    assert b.commits >= 1


def test_end_watcher_ignores_other_runs_markers():
    b = FakeBroker(2)
    publish_rows(FakeProducer(b), "t", [], "old", 2)
    publish_rows(FakeProducer(b), "t", [{"a": "1"}], "new", 2)
    w = EndWatcher(b, "new", 2)
    while w.poll(0) is not None:
        pass
    assert w.done and w.ended == {0, 1}


# --------------------------------------------------------------------------- full host run (moto S3 + Glue)
@pytest.fixture
def aws(monkeypatch):
    moto = pytest.importorskip("moto")
    import boto3
    monkeypatch.setenv("AWS_DEFAULT_REGION", "ap-south-1")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    with moto.mock_aws():
        s3 = boto3.client("s3", region_name="ap-south-1")
        s3.create_bucket(Bucket="lake", CreateBucketConfiguration={"LocationConstraint": "ap-south-1"})
        glue = boto3.client("glue", region_name="ap-south-1")
        glue.create_database(DatabaseInput={"Name": "ev_supply_gap_untrade"})
        yield s3, glue


def _upload(s3, folder: Path):
    for p in folder.rglob("*"):
        if p.is_file():
            s3.upload_file(str(p), "lake", f"bronze/untrade/{p.relative_to(folder).as_posix()}")


def test_full_run_stream_spark_publish_catalog(aws, tmp_path, spark, monkeypatch):
    from evsg.untrade import run as untrade_run
    from evsg.untrade import stream
    s3, glue = aws
    up = tmp_path / "upload"
    prep.prepare(make_project_zip(tmp_path / "p.zip"), up)
    _upload(s3, up)
    s3.put_object(Bucket="lake", Key="bronze/untrade/comtrade_api/processed/comtrade/USA/exports/2025/202501/laptops/CHN.csv",
                  Body=_csv(["cmdCode", "partnerISO", "partner_iso", "period", "primaryValue", "reporterCode"],
                            [["847130", "CHN", "CHN", "202501", "12.5", "842"]]).encode())

    def fake_stream_csv(broker, sink, csv_path, run_id, partitions=3, topic=stream.TOPIC):
        b = FakeBroker(partitions)
        produced = stream.publish_rows(FakeProducer(b), topic, stream.iter_csv(csv_path), run_id, partitions)
        return {"produced": produced, "consumed": stream.consume_run(b, sink, run_id, partitions, max_batch=2)}

    monkeypatch.setattr(stream, "stream_csv", fake_stream_csv)
    r = untrade_run.run("lake", "u1", tmp_path / "work", "ev_supply_gap_untrade", "unused", s3=s3, glue=glue, spark=spark)
    assert r["status"] == "success", r
    t = r["tables"]
    assert t["procurement_shipments"]["rows"] == 4 and t["procurement_shipments"]["origin"].startswith("SYNTHETIC")
    assert t["comtrade_trade"]["rows"] == 3                        # exact duplicate removed
    assert t["ev_registrations"]["rows"] == 3 and t["tradestat"]["rows"] == 1
    assert t["inventory_snapshot"]["rows"] == 3                    # notebook: exact duplicates dropped
    assert t["comtrade_api_usa"]["rows"] == 1
    api_cols = {c["Name"] for c in glue.get_table(DatabaseName="ev_supply_gap_untrade", Name="comtrade_api_usa")
                ["Table"]["StorageDescriptor"]["Columns"]}
    assert {"partner_iso", "partner_iso_api", "cmd_code", "primary_value"} <= api_cols
    assert r["checks"]["inventory_negative_available_rows"] == 1
    assert r["checks"]["production_actual_above_planned_rows"] == 1
    assert r["checks"]["shipment_non_positive_quantity_rows"] == 1
    assert r["checks"]["procurement_non_synthetic_flag_rows"] == 0
    # stream objects are in S3 Bronze, silver in silver/untrade/, nothing outside those prefixes
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket="lake")["Contents"]]
    assert any(k.startswith("bronze/untrade/procurement_stream/run_id=u1/") and k.endswith(".jsonl.gz") for k in keys)
    assert any(k.startswith("silver/untrade/comtrade_trade/") and k.endswith(".parquet") for k in keys)
    assert not any(k.startswith(("silver/", "gold/")) and not k.startswith("silver/untrade/") for k in keys)
    # Glue: types and origin labels
    tbl = glue.get_table(DatabaseName="ev_supply_gap_untrade", Name="procurement_shipments")["Table"]
    cols = {c["Name"]: c["Type"] for c in tbl["StorageDescriptor"]["Columns"]}
    assert cols["weight_kg"] == "double" and cols["arrival_date"] == "date" and cols["synthetic_record_flag"] == "boolean"
    assert tbl["Parameters"]["evsg_data_origin"] == "synthetic"
    assert tbl["StorageDescriptor"]["Location"] == "s3://lake/silver/untrade/procurement_shipments/"
    ct = glue.get_table(DatabaseName="ev_supply_gap_untrade", Name="comtrade_trade")["Table"]
    ctc = {c["Name"]: c["Type"] for c in ct["StorageDescriptor"]["Columns"]}
    assert ctc["cmd_code"] == "string" and ctc["primary_value"] == "double" and ctc["is_leaf"] == "boolean"
    assert ct["Parameters"]["evsg_data_origin"] == "public"
    inv = spark.read.parquet(str(tmp_path / "work/silver/inventory_snapshot"))
    assert dict(inv.dtypes)["stockout_flag"] == "boolean" and dict(inv.dtypes)["snapshot_date"] == "date"
    ev = spark.read.parquet(str(tmp_path / "work/silver/ev_registrations")).collect()
    assert {x["maker"] for x in ev} == {"TATA", "MG"} and any(x["rto"] is None for x in ev)   # trimmed, '' -> null
    # second run reuses the cached landing files and the stream already in S3
    r2 = untrade_run.run("lake", "u2", tmp_path / "work", "ev_supply_gap_untrade", "unused", skip_stream=True,
                         s3=s3, glue=glue, spark=spark)
    assert r2["status"] == "success" and r2["stream"]["reused_run_id"] == "u1" and r2["pull"]["downloaded"] == 0
    assert set(r2["catalog"]["updated"]) == set(t)


def test_missing_manifest_is_explained(aws, tmp_path, spark):
    from evsg.untrade import run as untrade_run
    s3, glue = aws
    with pytest.raises(RuntimeError, match="untrade-upload"):
        untrade_run.run("lake", "u1", tmp_path / "w", "ev_supply_gap_untrade", "x", s3=s3, glue=glue, spark=spark)


def test_default_database_follows_the_gold_database(monkeypatch):
    from evsg.untrade.run import default_database
    monkeypatch.delenv("UNTRADE_GLUE_DATABASE", raising=False)
    monkeypatch.setenv("GLUE_DATABASE", "ev_supply_gap_gold")
    assert default_database() == "ev_supply_gap_untrade"


# --------------------------------------------------------------------------- Comtrade Lambda (the project's own code)
def test_comtrade_lambda_writes_under_the_untrade_prefix(aws, monkeypatch):
    import importlib.util
    s3, _ = aws
    monkeypatch.setenv("BUCKET_NAME", "lake")
    monkeypatch.setenv("KEY_PREFIX", "bronze/untrade/comtrade_api/")
    path = Path(__file__).resolve().parents[1] / "lambdas/untrade_comtrade/lambda_ingest_un_trade.py"
    spec = importlib.util.spec_from_file_location("untrade_lambda", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    calls = []

    class Resp:
        status = 200
        def __init__(self, body): self.body = body
        def read(self): return self.body
        def __enter__(self): return self
        def __exit__(self, *a): return False

    def fake_urlopen(req, timeout=60):
        url = req.full_url if hasattr(req, "full_url") else req
        calls.append(url)
        rec = {"period": "202503", "reporterCode": 842, "partnerCode": 156, "cmdCode": "847130", "primaryValue": 12.5}
        return Resp(json.dumps({"data": [rec] if len(calls) % 2 else []}).encode())

    monkeypatch.setattr(mod.urllib.request, "urlopen", fake_urlopen)
    out = mod.lambda_handler({"period": "202503"}, None)
    assert out["period"] == "202503" and out["total_api_calls"] == len(calls) == out["expected_api_calls"]
    assert all("period=202503" in u for u in calls)
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket="lake", MaxKeys=1000)["Contents"]]
    assert keys and all(k.startswith("bronze/untrade/comtrade_api/") for k in keys)
    assert any("/processed/comtrade/USA/" in k and k.endswith(".csv") for k in keys)
    man = json.loads(s3.get_object(Bucket="lake", Key=out["manifest"])["Body"].read())
    assert man["status"] == "complete" and man["next_start"] is None
    # --- a run that hits the time limit continues in a new invocation, with the counts carried over
    class Ctx:
        invoked_function_arn = "arn:aws:lambda:ap-south-1:123456789012:function:x"
        def __init__(self, budget): self.left = budget
        def get_remaining_time_in_millis(self):
            self.left -= 1
            return 120_000 + self.left * 1000      # drops below the stop threshold after `budget` calls
    chained = []
    monkeypatch.setattr(mod, "_continue_later", lambda ctx, period, start, part, totals: chained.append((start, part, totals)))
    calls.clear()
    r1 = mod.lambda_handler({"period": "202503"}, Ctx(100))
    assert r1["statusCode"] == 202 and 50 < len(calls) < 255 and chained[-1][0] == len(calls) and chained[-1][1] == 2
    man = json.loads(s3.get_object(Bucket="lake", Key=r1["manifest"])["Body"].read())
    assert man["status"] == "partial" and man["next_start"] == len(calls)
    start, part, totals = chained[-1]
    r2 = mod.lambda_handler({"period": "202503", "start": start, "part": part, "totals": totals}, Ctx(10_000))
    assert r2["statusCode"] == 200 and r2["total_api_calls"] == r2["expected_api_calls"] == len(calls)
    assert len(set(calls)) == len(calls)                                    # no call made twice
    man = json.loads(s3.get_object(Bucket="lake", Key=r2["manifest"])["Body"].read())
    assert man["status"] == "complete" and man["parts"] == 2
    assert mod.auto_period(__import__("datetime").datetime(2026, 12, 6)) == "202606"
    assert mod.auto_period(__import__("datetime").datetime(2026, 3, 1)) == "202509"
    with pytest.raises(ValueError):
        mod.set_period("2025-01")


def test_prepare_resumes_after_an_interruption(tmp_path, monkeypatch):
    z = make_project_zip(tmp_path / "p.zip")
    real = prep.archive_stream_output

    def stop(*a, **kw):
        raise KeyboardInterrupt
    monkeypatch.setattr(prep, "archive_stream_output", stop)
    with pytest.raises(KeyboardInterrupt):
        prep.prepare(z, tmp_path / "upload")
    calls = []
    monkeypatch.setattr(prep, "archive_stream_output", real)
    monkeypatch.setattr(prep, "gzip_member", lambda *a, **kw: calls.append(a) or (0, 0))
    m = prep.prepare(z, tmp_path / "upload")
    assert calls == []                                    # finished files were not redone
    assert len(m["files"]) == 12 and m["procurement_rebuild"]["rows_written"] == 4
    assert not (tmp_path / "upload" / "_progress.json").exists() and (tmp_path / "upload.progress.json").exists()


# --------------------------------------------------------------------------- Eurostat Comext (bulk monthly files)
COMEXT_HEADER = ("REPORTER,PARTNER,TRADE_TYPE,PRODUCT_NC,PRODUCT_SITC,PRODUCT_CPA21,PRODUCT_BEC,PRODUCT_BEC5,PRODUCT_SECTION,"
                 "FLOW,STAT_PROCEDURE,SUPPL_UNIT,PERIOD,VALUE_EUR,VALUE_NAC,QUANTITY_KG,QUANTITY_SUPPL_UNIT")


def _inventory(sizes: dict) -> str:
    lines = ["NAME,SIZE,TYPE,DATE"] + [f"COMEXT_DATA/PRODUCTS/full_v2_{p}.7z,{n},7z,2026-11-13T08:35:31Z" for p, n in sizes.items()]
    lines += ["COMEXT_DATA/PRODUCTS/full_v2_202552.7z,97708252,7z,2026-11-13T08:35:33Z",        # annual: ignored
              "COMEXT_DATA/PRODUCTS/full_partxixu_v2_202505.7z,2086382,7z,2026-11-13T08:35:33Z"]  # other file: ignored
    return "\n".join(lines) + "\n"


def test_comext_inventory_and_month_choice():
    from evsg.untrade.comext import choose_periods, parse_inventory
    sizes = {f"2025{m:02d}": 46_000_000 for m in range(1, 13)} | {f"2026{m:02d}": 46_000_000 for m in range(1, 9)}
    sizes["202609"] = 27_491_829                                   # newest month, still being filled in
    inv = parse_inventory(_inventory(sizes))
    assert "202552" not in inv and len(inv) == 21 and inv["202508"]["name"] == "full_v2_202508.7z"
    chosen, skipped = choose_periods(inv, 12)
    assert chosen == [f"2025{m:02d}" for m in range(9, 13)] + [f"2026{m:02d}" for m in range(1, 9)]
    assert skipped == ["202609"]
    assert choose_periods(inv, 3, ["202501", "202503"]) == (["202501", "202503"], [])
    with pytest.raises(ValueError):
        choose_periods(inv, 3, ["209901"])


def _make_7z(tmp_path, period, rows, extra_member=False, header=COMEXT_HEADER):
    import subprocess
    d = tmp_path / f"src{period}"
    d.mkdir()
    (d / f"full_{period}.dat").write_text(header + "\n" + "\n".join(rows) + "\n")
    names = [f"full_{period}.dat"]
    if extra_member:
        (d / "evil.sh").write_text("echo")
        names.append("evil.sh")
    archive = tmp_path / f"full_v2_{period}.7z"
    subprocess.run(["7z", "a", "-bd", str(archive), *names], cwd=d, check=True, capture_output=True)
    return archive


@pytest.mark.skipif(__import__("shutil").which("7z") is None, reason="7-Zip not installed")
def test_comext_run_downloads_extracts_and_registers(aws, tmp_path, spark):
    from evsg.untrade import comext
    s3, glue = aws
    rows = {
        "202507": ["DE,CN,E,85076000,778,27.20,,,XVI,1,1,NAR,202507,1000.5,1000.5,250,10",
                   "FR,US,E,87038010,781,29.10,,,XVII,2,1,NAR,202507,99,99,40,1"],
        "202508": ["DE,CN,E,85076000,778,27.20,,,XVI,1,1,NAR,202508,2000,2000,500,20",
                   "IT,KR,E,85076000,778,27.20,,,XVI,1,1,NAR,202508,,,,",
                   "NL,IN,E,85044095,778,27.11,,,XVI,1,1,NAR,202508,5,5,1,0"],
    }
    archives = {p: _make_7z(tmp_path, p, r) for p, r in rows.items()}
    sizes = {p: a.stat().st_size for p, a in archives.items()}
    sizes["202509"] = 1                                             # far too small: treated as incomplete
    downloads = []

    def fake_http(url, dest, expected_size=None):
        p = re.search(r"full_v2_(\d{6})\.7z", url).group(1)
        downloads.append(p)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(archives[p].read_bytes())
        assert dest.stat().st_size == expected_size
        return expected_size

    r = comext.run("lake", "ev_supply_gap_untrade", months=2, work=tmp_path / "w", s3=s3, glue=glue, spark=spark,
                   fetch_inventory=lambda: _inventory(sizes), http=fake_http)
    assert r["status"] == "success" and r["periods"] == ["202507", "202508"] and r["skipped_incomplete"] == ["202509"]
    assert r["added"]["rows"] == 5 and r["added"]["months"] == 2 and downloads == ["202507", "202508"]
    m8 = next(m for m in r["months"] if m["period"] == "202508")
    assert m8["checks"] == {"rows_with_other_period": 0, "rows_without_value_eur": 1}
    keys = {o["Key"] for o in s3.list_objects_v2(Bucket="lake")["Contents"]}
    assert "bronze/untrade/comext/raw/full_v2_202508.7z" in keys
    assert "bronze/untrade/comext/extracted/period=202508/full_202508.dat" in keys
    assert any(k.startswith("silver/untrade/comext_trade/period=202508/") and k.endswith(".parquet") for k in keys)
    assert "metadata/untrade/comext/period=202508.json" in keys
    t = glue.get_table(DatabaseName="ev_supply_gap_untrade", Name="comext_trade")["Table"]
    assert t["PartitionKeys"] == [{"Name": "period", "Type": "string"}]
    assert t["Parameters"]["projection.enabled"] == "true" and t["Parameters"]["evsg_data_origin"] == "public"
    assert t["Parameters"]["storage.location.template"] == "s3://lake/silver/untrade/comext_trade/period=${period}/"
    cols = {c["Name"]: c["Type"] for c in t["StorageDescriptor"]["Columns"]}
    assert cols["value_eur"] == "double" and cols["product_nc"] == "string" and cols["product_hs6"] == "string"
    assert "period" not in cols and cols["source_period"] == "string" and cols["flow_desc"] == "string"
    assert not (tmp_path / "w" / "202508").exists()                 # one month on disk at a time
    # second run: both months already done, nothing downloaded again
    r2 = comext.run("lake", "ev_supply_gap_untrade", months=2, work=tmp_path / "w", s3=s3, glue=glue, spark=spark,
                    fetch_inventory=lambda: _inventory(sizes), http=fake_http)
    assert [m["status"] for m in r2["months"]] == ["already done", "already done"] and downloads == ["202507", "202508"]


@pytest.mark.skipif(__import__("shutil").which("7z") is None, reason="7-Zip not installed")
def test_comext_extract_refuses_unexpected_archive_content(tmp_path):
    from evsg.untrade.comext import extract
    with pytest.raises(RuntimeError, match="expected one"):
        extract(_make_7z(tmp_path, "202501", ["x"], extra_member=True), tmp_path / "out")
    assert not (tmp_path / "out" / "evil.sh").exists()


@pytest.mark.skipif(__import__("shutil").which("7z") is None, reason="7-Zip not installed")
def test_comext_reads_the_older_column_names(tmp_path, spark):
    from evsg.untrade.comext import extract, to_silver
    old = ("DECLARANT,DECLARANT_ISO,PARTNER,PARTNER_ISO,TRADE_TYPE,PRODUCT_NC,PRODUCT_SITC,PRODUCT_CPA2002,PRODUCT_CPA2008,"
           "PRODUCT_CPA2_1,PRODUCT_BEC,PRODUCT_SECTION,FLOW,STAT_REGIME,SUPP_UNIT,PERIOD,VALUE_IN_EUROS,QUANTITY_IN_KG,SUP_QUANTITY")
    a = _make_7z(tmp_path, "202509", ["004,DE,720,CN,E,85076000,778,,,,,XVI,1,1,,202509,12.5,3,0"], header=old)
    dat = extract(a, tmp_path / "x")
    assert dat.name == "full_202509.dat"
    r = to_silver(spark, dat, "202509", tmp_path / "x" / "silver")
    df = spark.read.parquet(str(tmp_path / "x" / "silver"))
    assert r["rows"] == 1 and {"reporter", "value_eur", "quantity_kg", "stat_procedure"} <= set(df.columns)
    assert df.collect()[0]["value_eur"] == 12.5 and r["checks"]["rows_with_other_period"] == 0
