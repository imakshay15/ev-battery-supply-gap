"""Upload files to S3 and verify each upload by comparing sizes."""
from __future__ import annotations

from pathlib import Path


class UploadError(RuntimeError):
    pass


def upload_dir(s3, bucket: str, prefix: str, local_dir: Path, pattern: str = "*.jsonl") -> list[str]:
    """`s3` is a boto3 S3 client (a fake in tests). Credentials come from the IAM role, never from files."""
    keys = []
    for path in sorted(Path(local_dir).glob(pattern)):
        key = f"{prefix.rstrip('/')}/{path.name}"
        size = path.stat().st_size
        with open(path, "rb") as fh:
            s3.put_object(Bucket=bucket, Key=key, Body=fh.read())
        remote = s3.head_object(Bucket=bucket, Key=key)["ContentLength"]
        if remote != size:
            raise UploadError(f"{key}: local {size} bytes but S3 has {remote} bytes")
        keys.append(key)
    return keys
