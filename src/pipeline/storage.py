"""Optional long-term storage of run artifacts in S3-compatible Object Storage.

Enabled when ``ARTIFACTS_S3_BUCKET`` is set. Works with any S3-compatible
endpoint (AWS, Nebius Object Storage, MinIO) via ``AWS_*`` / ``S3_ENDPOINT_URL``
environment variables. ``boto3`` is imported lazily so the dependency is only
needed when upload is actually used.
"""
from __future__ import annotations

import os
from pathlib import Path


def maybe_upload_run(run_dir: Path, run_id: str) -> str | None:
    """Upload the whole ``runs/<run-id>/`` tree to S3; return the s3:// URI.

    Returns ``None`` (a no-op) when ``ARTIFACTS_S3_BUCKET`` is not configured,
    so the pipeline runs fine with local-only storage.
    """
    bucket = os.environ.get("ARTIFACTS_S3_BUCKET")
    if not bucket:
        return None

    import boto3  # lazy

    prefix = os.environ.get("ARTIFACTS_S3_PREFIX", "runs").strip("/")
    endpoint = os.environ.get("S3_ENDPOINT_URL")  # set for Nebius/MinIO
    client = boto3.client("s3", endpoint_url=endpoint)

    key_root = f"{prefix}/{run_id}"
    for path in run_dir.rglob("*"):
        if path.is_file():
            key = f"{key_root}/{path.relative_to(run_dir).as_posix()}"
            client.upload_file(str(path), bucket, key)

    return f"s3://{bucket}/{key_root}"
