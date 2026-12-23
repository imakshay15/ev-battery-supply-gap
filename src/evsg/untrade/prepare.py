"""Build the S3 upload folder for UN_TRADE_BIG_DATA from the project zip (runs on the laptop, standard library only).

  python3 src/evsg/untrade/prepare.py --zip ~/Downloads/UN_TRADE_BIG_DATA__compressed.zip --out ~/Downloads/bigdata/untrade_upload

Only ALLOW-LISTED data files are copied. Everything else in the zip (code, notes, .env, API-key files,
.venv, __MACOSX, .DS_Store) is never read or copied; the manifest lists those names as "not staged".
Every staged text file is also scanned for credential patterns, and the run stops if one is found.

Output (uploaded as-is to s3://<bucket>/bronze/untrade/ with `aws s3 sync`):
  comtrade_bulk/TradeData_*.csv.gz            UN Comtrade bulk download (public)
  comtrade_json/TradeData.json.gz             the same API data as one JSON array (public, kept as raw)
  government/processed/*.csv.gz               VAHAN EV registrations by maker/RTO, TradeStat (public)
  government/raw/*.xlsx                       the original government workbooks (public)
  synthetic/<table>.csv.gz                    synthetic OEM tables (SYNTHETIC)
  procurement/procurement_source.csv.gz       vendor procurement rows rebuilt from the Kafka output (SYNTHETIC)
  procurement_history/kafka_output_jsonl.tar.gz  the original Kafka consumer output, unchanged (SYNTHETIC)
  _manifest.json                              files, sizes, SHA-256, row counts, origin labels
"""
from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import sys
import tarfile
import zipfile
from datetime import datetime, timezone
from pathlib import Path

csv.field_size_limit(10 * 1024 * 1024)

# (pattern on the path inside the project folder, destination template, origin label, how)
RULES = [
    (r"TradeData_[0-9_]+\.csv", "comtrade_bulk/{name}.gz", "public: UN Comtrade bulk download", "gzip"),
    (r"TradeData\.json", "comtrade_json/{name}.gz", "public: UN Comtrade API response", "gzip"),
    (r"data/processed_government/[A-Za-z0-9_.-]+\.csv", "government/processed/{name}.gz",
     "public: Government of India (VAHAN, TradeStat), processed", "gzip"),
    (r"data/government/[A-Za-z0-9_.-]+\.xlsx", "government/raw/{name}", "public: Government of India workbook", "copy"),
    (r"data/synthetic/[a-z_]+\.csv", "synthetic/{name}.gz", "SYNTHETIC: generated OEM table", "gzip"),
]
STREAM_OUTPUT = re.compile(r"output/[A-Za-z0-9_.-]+\.jsonl")

SECRET_PATTERNS = [
    re.compile(rb"\b(AKIA|ASIA)[0-9A-Z]{16}\b"),                       # AWS access key id
    re.compile(rb"aws_secret_access_key", re.I),
    re.compile(rb"\bsk-[A-Za-z0-9_-]{20,}"),                             # OpenAI/Anthropic-style keys
    re.compile(rb"\bdapi[0-9a-f]{32}\b"),                                # Databricks token
    re.compile(rb"\bxox[abposr]-[A-Za-z0-9-]{10,}"),                     # Slack token
    re.compile(rb"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    re.compile(rb"\bgh[pousr]_[A-Za-z0-9]{30,}\b"),                      # GitHub token
]


class SecretFound(RuntimeError):
    pass


def scan(line: bytes, where: str) -> None:
    for pat in SECRET_PATTERNS:
        if pat.search(line):
            # never print the matched value itself
            raise SecretFound(f"credential-like pattern '{pat.pattern[:30]!r}' in {where}; nothing was uploaded")


def project_root(names: list[str]) -> str:
    """'UN_TRADE_BIG_DATA_/' when every member sits in one top folder, else ''."""
    real = [n for n in names if not n.startswith("__MACOSX/")]
    tops = {n.split("/", 1)[0] for n in real if "/" in n}
    return (tops.pop() + "/") if len(tops) == 1 and all("/" in n for n in real) else ""


def skipped_member(rel: str) -> bool:
    parts = rel.split("/")
    return any(p.startswith(".") or p in ("__MACOSX", "__pycache__") for p in parts)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def to_utf8(line: bytes) -> tuple[bytes, bool]:
    """CSV exports mix encodings (the Comtrade bulk files hold Windows-1252 names such as C\xf4te d'Ivoire).
    Lines that are not valid UTF-8 are decoded as Windows-1252 (Latin-1 for its 5 unused bytes) and re-encoded."""
    try:
        line.decode("utf-8")
        return line, False
    except UnicodeDecodeError:
        try:
            return line.decode("cp1252").encode("utf-8"), True
        except UnicodeDecodeError:
            return line.decode("latin-1").encode("utf-8"), True


def gzip_member(z: zipfile.ZipFile, member: str, target: Path, is_csv: bool) -> tuple[int | None, int]:
    """Copy one zip member to target.gz, scanning every line; CSV files are written as UTF-8.
    Returns (CSV data-row count or None, number of lines converted to UTF-8)."""
    converted = 0
    with z.open(member) as src, open(target, "wb") as raw, gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as gz:
        for i, line in enumerate(src, 1):
            scan(line, f"{member} line {i}")
            if is_csv:
                line, changed = to_utf8(line)
                converted += changed
            gz.write(line)
    rows = None
    if is_csv:  # count records properly (quoted fields can hold newlines)
        with gzip.open(target, "rt", encoding="utf-8-sig", newline="") as fh:
            rows = sum(1 for _ in csv.reader(fh)) - 1
    return rows, converted


def rebuild_procurement(z: zipfile.ZipFile, members: list[str], out_csv: Path) -> dict:
    """The original source CSV is not in the zip, only the Kafka consumer output. Every event carries the
    full source row (payload) and its row_number. Keep the first event per row_number (the output holds
    replays), in consumer order, and add source_row_number as the first column."""
    seen: set[int] = set()
    header: list[str] | None = None
    events = dupes = bad = 0
    with open(out_csv, "wb") as raw, gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as gz:
        text = io.TextIOWrapper(gz, encoding="utf-8", newline="")
        writer = None
        for m in members:
            with z.open(m) as fh:
                for i, line in enumerate(fh, 1):
                    if not line.strip():
                        continue
                    scan(line, f"{m} line {i}")
                    events += 1
                    try:
                        e = json.loads(line)
                        rn, payload = int(e["row_number"]), e["payload"]
                        if not isinstance(payload, dict):
                            raise ValueError
                    except (ValueError, KeyError, TypeError):
                        bad += 1
                        continue
                    if rn in seen:
                        dupes += 1
                        continue
                    seen.add(rn)
                    if header is None:
                        header = list(payload)
                        writer = csv.DictWriter(text, fieldnames=["source_row_number", *header], extrasaction="raise")
                        writer.writeheader()
                    if list(payload) != header:
                        raise ValueError(f"{m} line {i}: payload columns differ from the first event")
                    writer.writerow({"source_row_number": rn, **payload})
        text.flush()
        text.detach()
    return {"events_read": events, "rows_written": len(seen), "replayed_events_dropped": dupes,
            "unparseable_events": bad, "columns": 1 + len(header or []),
            "row_number_min": min(seen) if seen else None, "row_number_max": max(seen) if seen else None}


def archive_stream_output(z: zipfile.ZipFile, members: list[str], target: Path, root: str) -> int:
    with open(target, "wb") as raw, gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as gz, \
            tarfile.open(fileobj=gz, mode="w|") as tar:
        for m in members:
            info = z.getinfo(m)
            ti = tarfile.TarInfo(name=m[len(root):])
            ti.size, ti.mtime, ti.mode = info.file_size, 0, 0o644
            with z.open(m) as fh:
                tar.addfile(ti, fh)
    return len(members)


def summarize_not_staged(names: list[str]) -> dict:
    """Files listed by name, folders (e.g. .venv with thousands of files) as 'folder/': file count."""
    out: dict = {}
    for n in names:
        parts = n.split("/")
        key = n if len(parts) == 1 else (parts[0] + "/" if parts[0].startswith((".", "__")) or len(parts) > 2 else n)
        out[key] = out.get(key, 0) + 1
    return dict(sorted(out.items()))


def prepare(zip_path: Path, out: Path) -> dict:
    out = Path(out)
    if out.exists():
        raise SystemExit(f"{out} already exists; move it away first (nothing is overwritten)")
    # Resumable: finished files are recorded in <out>.partial/_progress.json, so a run that was stopped
    # (for example by a time limit) continues where it left off. Unfinished files are rewritten.
    work = out.with_name(out.name + ".partial")
    work.mkdir(parents=True, exist_ok=True)
    progress_file = work / "_progress.json"
    done = json.loads(progress_file.read_text()) if progress_file.exists() else {}

    def record(entry: dict, extra: dict | None = None) -> None:
        done[entry["key"]] = {"entry": entry, "extra": extra}
        tmp = work / "_progress.json.tmp"
        tmp.write_text(json.dumps(done))
        os.replace(tmp, progress_file)
    z = zipfile.ZipFile(zip_path)
    names = [i.filename for i in z.infolist() if not i.is_dir()]
    root = project_root(names)
    files, not_staged, stream_members = [], [], []
    for n in sorted(names):
        rel = n[len(root):] if n.startswith(root) else n
        if not n.startswith(root) or skipped_member(rel):
            not_staged.append(rel)
            continue
        if STREAM_OUTPUT.fullmatch(rel):
            stream_members.append(n)
            continue
        rule = next((r for r in RULES if re.fullmatch(r[0], rel)), None)
        if rule is None:
            not_staged.append(rel)
            continue
        _, dest_t, origin, how = rule
        key = dest_t.format(name=Path(rel).name)
        target = work / key
        if key in done and target.exists() and target.stat().st_size == done[key]["entry"]["bytes"]:
            files.append(done[key]["entry"])
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        converted = 0
        if how == "gzip":
            rows, converted = gzip_member(z, n, target, rel.endswith(".csv"))
        else:
            with z.open(n) as src, open(target, "wb") as dst:
                shutil.copyfileobj(src, dst)
            rows = None
        files.append({"key": key, "source": rel, "origin": origin, "bytes": target.stat().st_size,
                      "sha256": sha256_file(target), **({"rows": rows} if rows is not None else {}),
                      **({"lines_converted_to_utf8": converted} if converted else {})})
        record(files[-1])
        print(f"staged {key} ({target.stat().st_size / 1e6:.1f} MB{'' if rows is None else f', {rows:,} rows'})", flush=True)
    procurement = None
    if stream_members:
        key = "procurement/procurement_source.csv.gz"
        if key in done and (work / key).exists() and (work / key).stat().st_size == done[key]["entry"]["bytes"]:
            files.append(done[key]["entry"])
            procurement = done[key]["extra"]
        else:
            (work / "procurement").mkdir(parents=True, exist_ok=True)
            procurement = rebuild_procurement(z, stream_members, work / key)
            files.append({"key": key, "source": f"{len(stream_members)} files under output/ (payloads)",
                          "origin": "SYNTHETIC: vendor procurement benchmark (synthetic_record_flag=TRUE)",
                          "bytes": (work / key).stat().st_size, "sha256": sha256_file(work / key),
                          "rows": procurement["rows_written"]})
            record(files[-1], procurement)
            print(f"staged {key} ({procurement['rows_written']:,} unique rows from {procurement['events_read']:,} events)", flush=True)
        key = "procurement_history/kafka_output_jsonl.tar.gz"
        if key in done and (work / key).exists() and (work / key).stat().st_size == done[key]["entry"]["bytes"]:
            files.append(done[key]["entry"])
        else:
            (work / "procurement_history").mkdir(parents=True, exist_ok=True)
            n_files = archive_stream_output(z, stream_members, work / key, root)
            files.append({"key": key, "source": f"{n_files} files under output/ (unchanged)",
                          "origin": "SYNTHETIC: original Kafka consumer output", "bytes": (work / key).stat().st_size,
                          "sha256": sha256_file(work / key)})
            record(files[-1])
            print(f"staged {key} ({(work / key).stat().st_size / 1e6:.1f} MB)", flush=True)
    manifest = {
        "prepared_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "source_zip": Path(zip_path).name, "source_zip_bytes": Path(zip_path).stat().st_size,
        "files": files, "procurement_rebuild": procurement,
        "not_staged": summarize_not_staged(not_staged),
        "note": "Only allow-listed data files are staged. Code, notes and credential files are never copied.",
    }
    (work / "_manifest.json").write_text(json.dumps(manifest, indent=1))
    # the progress file is not part of the upload: keep it beside the output folder
    os.replace(progress_file, out.with_name(out.name + ".progress.json"))
    os.replace(work, out)
    return manifest


def main(argv=None) -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--zip", required=True, type=Path)
    p.add_argument("--out", required=True, type=Path)
    a = p.parse_args(argv)
    try:
        m = prepare(a.zip.expanduser(), a.out.expanduser())
    except SecretFound as exc:
        sys.exit(f"STOPPED: {exc}")
    total = sum(f["bytes"] for f in m["files"])
    print(json.dumps({"staged_files": len(m["files"]), "staged_mb": round(total / 1e6, 1),
                      "not_staged_files": sum(m["not_staged"].values()), "out": str(a.out)}, indent=1))


if __name__ == "__main__":
    main()
