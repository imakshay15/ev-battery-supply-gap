"""Run source adapters and write their raw payloads plus a manifest to Bronze.

Layout (documented in docs/DATA_CONTRACT.md):
  bronze/<source>/ingest_date=YYYY-MM-DD/run_id=<id>/<payload name>
  metadata/manifests/<source>/ingest_date=YYYY-MM-DD/run_id=<id>.json        success manifest
  metadata/manifests/<source>/ingest_date=YYYY-MM-DD/run_id=<id>.error.json  last failure, if any

Rules
  * Sources are independent. One failing source does not stop the others.
  * A source whose success manifest already exists for this run id is skipped, so a retry of
    the same scheduled run only redoes the sources that failed.
  * Payload objects are written with If-None-Match: * (never overwritten).
  * The success manifest is written last, so its presence means every payload is in place.
"""
from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone

from evsg.sources.base import FetchResult, HttpClient, SourceAdapter

log = logging.getLogger("evsg.ingest")


def manifest_key(source: str, ingest_date: str, run_id: str, error: bool = False) -> str:
    return f"metadata/manifests/{source}/ingest_date={ingest_date}/run_id={run_id}{'.error' if error else ''}.json"


def payload_key(source: str, ingest_date: str, run_id: str, name: str) -> str:
    return f"bronze/{source}/ingest_date={ingest_date}/run_id={run_id}/{name}"


def _log(**fields) -> None:
    log.info(json.dumps(fields, default=str))


def ingest_sources(adapters: list[SourceAdapter], sink, client: HttpClient, ingest_date: str, run_id: str,
                   now=lambda: datetime.now(timezone.utc)) -> dict:
    summary: dict[str, dict] = {}
    for adapter in adapters:
        name = adapter.name
        ok_key = manifest_key(name, ingest_date, run_id)
        if sink.exists(ok_key):
            summary[name] = {"status": "skipped_already_complete", "manifest": ok_key}
            _log(event="source_skipped", source=name, run_id=run_id, reason="manifest exists")
            continue
        t0 = time.monotonic()
        try:
            result: FetchResult = adapter.fetch(client, ingest_date)
            objects = []
            for p in result.payloads:
                key = payload_key(name, ingest_date, run_id, p.name)
                outcome = sink.put_if_absent(key, p.body, p.content_type,
                                             metadata={"sha256": p.sha256, "source": name, "provenance": result.provenance})
                objects.append({"key": key, "sha256": p.sha256, "bytes": len(p.body), "url": p.url,
                                "record_count": p.record_count, "write": outcome})
            manifest = {
                "source": name, "run_id": run_id, "ingest_date": ingest_date,
                "retrieved_at_utc": now().isoformat(timespec="seconds"), "status": "complete",
                "provenance": result.provenance, "licence": result.licence, "schema_version": result.schema_version,
                "objects": objects, "warnings": result.warnings,
                "record_count": sum(o["record_count"] or 0 for o in objects),
            }
            sink.put_if_absent(ok_key, json.dumps(manifest, indent=2).encode())
            summary[name] = {"status": "complete", "objects": len(objects),
                             "new_objects": sum(o["write"] == "written" for o in objects),
                             "records": manifest["record_count"], "warnings": result.warnings,
                             "seconds": round(time.monotonic() - t0, 2)}
            _log(event="source_complete", source=name, run_id=run_id, **summary[name])
        except Exception as exc:  # noqa: BLE001 - one source must not stop the others
            err = {"source": name, "run_id": run_id, "ingest_date": ingest_date, "status": "failed",
                   "failed_at_utc": now().isoformat(timespec="seconds"), "error": f"{type(exc).__name__}: {exc}"}
            sink.put(manifest_key(name, ingest_date, run_id, error=True), json.dumps(err, indent=2).encode())
            summary[name] = {"status": "failed", "error": err["error"]}
            log.error(json.dumps({"event": "source_failed", **err}))
    return summary
