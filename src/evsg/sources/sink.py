"""Where raw payloads land: an S3 bucket (on AWS) or a local folder laid out like the bucket.

Bronze objects are immutable. `put_if_absent` uses the S3 conditional write header
If-None-Match: * so a retried run can never overwrite what an earlier attempt stored: the
second write gets HTTP 412 and is reported as "exists". Same object key + same run id means
the run is idempotent.
"""
from __future__ import annotations

import json
import os
from pathlib import Path


class S3Sink:
    def __init__(self, bucket: str, client=None):
        if not bucket:
            raise ValueError("LAKE_BUCKET is not set.")
        if client is None:
            import boto3  # provided by the Lambda runtime and by requirements-streaming.txt
            client = boto3.client("s3")
        self.bucket, self.s3 = bucket, client

    def describe(self) -> str:
        return f"s3://{self.bucket}"

    def put_if_absent(self, key: str, body: bytes, content_type: str = "application/json",
                      metadata: dict | None = None) -> str:
        from botocore.exceptions import ClientError
        try:
            self.s3.put_object(Bucket=self.bucket, Key=key, Body=body, ContentType=content_type,
                               Metadata=metadata or {}, IfNoneMatch="*")
            return "written"
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if code in ("PreconditionFailed", "ConditionalRequestConflict") or status in (409, 412):
                return "exists"
            raise

    def put(self, key: str, body: bytes, content_type: str = "application/json") -> None:
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=body, ContentType=content_type)

    def exists(self, key: str) -> bool:
        from botocore.exceptions import ClientError
        try:
            self.s3.head_object(Bucket=self.bucket, Key=key)
            return True
        except ClientError as exc:
            if exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode") == 404 or \
                    exc.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                return False
            raise


class LocalSink:
    """Same behaviour on the local disk (development, tests, and the landing cache)."""

    def __init__(self, root: Path):
        self.root = Path(root)

    def describe(self) -> str:
        return str(self.root)

    def _path(self, key: str) -> Path:
        path = (self.root / key).resolve()
        if self.root.resolve() not in path.parents:
            raise ValueError(f"key escapes the sink root: {key}")
        return path

    def put_if_absent(self, key: str, body: bytes, content_type: str = "application/json",
                      metadata: dict | None = None) -> str:
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        except FileExistsError:
            return "exists"
        with os.fdopen(fd, "wb") as fh:
            fh.write(body)
        if metadata:
            path.with_name(path.name + ".meta.json").write_text(json.dumps(metadata))
        return "written"

    def put(self, key: str, body: bytes, content_type: str = "application/json") -> None:
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".tmp")
        tmp.write_bytes(body)
        os.replace(tmp, path)

    def exists(self, key: str) -> bool:
        return self._path(key).exists()
