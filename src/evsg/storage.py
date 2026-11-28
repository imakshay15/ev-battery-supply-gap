"""S3 storage adapter: the same pipeline runs on a laptop (local folders) or on EC2 against S3.

Spark runs in local mode on one host and works on local disk. This module moves data between
S3 and that disk, so no Spark-S3 connector jars are needed:

  pull    copy Bronze objects of COMPLETE runs (those with a success manifest) into lake/landing/
  publish upload Silver, Gold, quarantine tables and quality reports after a successful build

Credentials come from the default AWS chain (instance role on EC2, your profile on a laptop).
Bronze is never written here. Gold uploads are sync-style: new files first, then objects that are
no longer part of the table are deleted (the bucket is versioned, so old versions remain recoverable).
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

LIVE_SOURCES = ["open_meteo", "gdelt_doc", "news_stream", "comtrade"]
FILE_SOURCES = ["public_files", "synthetic_oem"]


def _list(s3, bucket: str, prefix: str):
    token = None
    while True:
        kw = {"Bucket": bucket, "Prefix": prefix}
        if token:
            kw["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kw)
        yield from resp.get("Contents", [])
        if not resp.get("IsTruncated"):
            return
        token = resp["NextContinuationToken"]


def _download(s3, bucket: str, key: str, root: Path) -> bool:
    target = Path(root) / key
    if target.exists():
        return False  # Bronze objects are immutable: an existing local copy is the same object
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(target.name + ".part")
    s3.download_file(bucket, key, str(tmp))
    tmp.replace(target)
    return True


def complete_manifests(s3, bucket: str, source: str) -> list[dict]:
    out = []
    for obj in _list(s3, bucket, f"metadata/manifests/{source}/"):
        if obj["Key"].endswith(".json") and not obj["Key"].endswith(".error.json"):
            m = json.loads(s3.get_object(Bucket=bucket, Key=obj["Key"])["Body"].read())
            if m.get("status") == "complete":
                out.append(m)
    return sorted(out, key=lambda m: (m.get("retrieved_at_utc", ""), m["run_id"]))


def pull(s3, bucket: str, landing: Path, lookback_runs: int = 120) -> dict:
    """Download Bronze objects listed in success manifests. Returns local folders for the latest
    public-file and synthetic loads, and counts per live source."""
    landing = Path(landing)
    report: dict = {"downloaded": 0, "sources": {}}
    for source in FILE_SOURCES + LIVE_SOURCES:
        mans = complete_manifests(s3, bucket, source)
        if source in FILE_SOURCES:
            mans = mans[-1:]            # only the newest complete file set is used
        else:
            mans = mans[-lookback_runs:]
        n = 0
        for m in mans:
            for o in m.get("objects", []):
                n += _download(s3, bucket, o["key"], landing)
        report["downloaded"] += n
        report["sources"][source] = {"runs": len(mans), "new_files": n,
                                     "latest_run": mans[-1]["run_id"] if mans else None}
        if source in FILE_SOURCES and mans:
            m = mans[-1]
            report[f"{source}_dir"] = str(landing / f"bronze/{source}/ingest_date={m['ingest_date']}/run_id={m['run_id']}")
    # The Kafka consumer writes batch files directly (no manifest): take every object under its prefix.
    n = 0
    for obj in _list(s3, bucket, "bronze/news_stream/"):
        if obj["Key"].endswith(".jsonl"):
            n += _download(s3, bucket, obj["Key"], landing)
    report["sources"]["news_stream"]["new_files"] += n
    report["downloaded"] += n
    return report


def _files(local_dir: Path) -> list[Path]:
    return sorted(p for p in Path(local_dir).rglob("*")
                  if p.is_file() and not p.name.startswith((".", "_")) and not p.name.endswith(".crc"))


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def _sync_table(s3, bucket: str, local_dir: Path, prefix: str) -> list[dict]:
    """Upload every data file of one table, then remove remote files that are no longer part of it."""
    uploaded, keep = [], set()
    for f in _files(local_dir):
        key = f"{prefix}/{f.relative_to(local_dir).as_posix()}"
        s3.upload_file(str(f), bucket, key)
        keep.add(key)
        uploaded.append({"key": key, "bytes": f.stat().st_size, "sha256": _sha256(f)})
    stale = [o["Key"] for o in _list(s3, bucket, prefix + "/") if o["Key"] not in keep]
    for i in range(0, len(stale), 1000):
        s3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in stale[i:i + 1000]], "Quiet": True})
    return uploaded


def publish(s3, bucket: str, lake: Path, output: Path, run_id: str, status: str) -> dict:
    """Upload results. Gold only when status == 'success'. Quarantine and quality reports always."""
    lake, output = Path(lake), Path(output)
    silver, gold = lake / "silver", lake / "gold"
    files: list[dict] = []
    if silver.exists():
        for t in sorted(p for p in silver.iterdir() if p.is_dir()):
            if t.name.startswith("quarantine_"):
                files += _sync_table(s3, bucket, t, f"quarantine/{t.name.removeprefix('quarantine_')}")
            elif status == "success":
                files += _sync_table(s3, bucket, t, f"silver/{t.name}")
    if status == "success" and gold.exists():
        for t in sorted(p for p in gold.iterdir() if p.is_dir() and not p.name.startswith("_")):
            files += _sync_table(s3, bucket, t, f"gold/{t.name}")   # the _csv copies stay local (not crawled)
        if (gold / "_meta.json").exists():
            s3.upload_file(str(gold / "_meta.json"), bucket, "metadata/gold/_meta.json")
    for name in ("validation_report.json", "VALIDATION_REPORT.md"):
        if (output / name).exists():
            s3.upload_file(str(output / name), bucket, f"metadata/quality-reports/run_id={run_id}/{name}")
            s3.upload_file(str(output / name), bucket, f"metadata/quality-reports/latest/{name}")
    manifest = {"run_id": run_id, "status": status, "finished_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "files": len(files), "bytes": sum(f["bytes"] for f in files), "objects": files}
    s3.put_object(Bucket=bucket, Key=f"metadata/pipeline-runs/run_id={run_id}.json", Body=json.dumps(manifest, indent=2).encode())
    return {k: v for k, v in manifest.items() if k != "objects"}


def pull_gold(s3, bucket: str, gold_dir: Path) -> int:
    """Read-only copy of the published Gold layer (for a dashboard or MCP server that does not build it)."""
    n = 0
    for obj in _list(s3, bucket, "gold/"):
        target = Path(gold_dir) / obj["Key"].removeprefix("gold/")
        target.parent.mkdir(parents=True, exist_ok=True)
        s3.download_file(bucket, obj["Key"], str(target))
        n += 1
    meta = Path(gold_dir) / "_meta.json"
    try:
        s3.download_file(bucket, "metadata/gold/_meta.json", str(meta))
    except Exception:  # noqa: BLE001 - optional
        pass
    return n
