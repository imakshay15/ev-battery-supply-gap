"""Copy the published Gold layer from S3 to a local folder (read-only use by the MCP server or dashboard).

  python -m evsg.mcp_server.sync_gold --bucket $LAKE_BUCKET --to ~/evsg-gold
  EVSG_LAKE_DIR=~/evsg-gold-root python -m evsg.mcp_server.server       # gold is read from <root>/gold

Needs only s3:GetObject/ListBucket on gold/* and metadata/*. The validation report is copied too,
so get_data_quality answers from the same run.
"""
from __future__ import annotations

import argparse
import os
from pathlib import Path


def main() -> None:
    import boto3
    from evsg.storage import pull_gold
    p = argparse.ArgumentParser()
    p.add_argument("--bucket", default=os.environ.get("LAKE_BUCKET"))
    p.add_argument("--to", required=True, help="root folder; files go to <to>/gold and <to>/output")
    a = p.parse_args()
    s3 = boto3.client("s3")
    root = Path(a.to).expanduser()
    n = pull_gold(s3, a.bucket, root / "gold")
    (root / "output").mkdir(parents=True, exist_ok=True)
    s3.download_file(a.bucket, "metadata/quality-reports/latest/validation_report.json", str(root / "output" / "validation_report.json"))
    print(f"copied {n} gold objects to {root / 'gold'}. Run with EVSG_LAKE_DIR={root} EVSG_OUTPUT_DIR={root / 'output'}")


if __name__ == "__main__":
    main()
