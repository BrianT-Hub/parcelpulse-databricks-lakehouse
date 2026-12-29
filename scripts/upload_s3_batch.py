"""Upload a synthetic ParcelPulse batch and publish READY only when complete."""

from __future__ import annotations

import argparse
import json
import re
from datetime import datetime
from pathlib import Path

import boto3


LOOKUP_FILES = (
    "account_filters.tsv",
    "account_mapping.tsv",
    "dc_lookup.tsv",
    "holidays.tsv",
    "service_levels.tsv",
    "transit_times.tsv",
    "vf_calendar.tsv",
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset-root", required=True, type=Path)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument(
        "--parcel-file",
        action="append",
        default=[],
        help="Parcel filename to include; repeat for multiple files. Defaults to all.",
    )
    parser.add_argument("--upload-lookups", action="store_true")
    parser.add_argument("--profile")
    parser.add_argument("--region", default="us-east-1")
    return parser.parse_args()


def validate_batch_id(value: str) -> str:
    if not re.fullmatch(r"\d{8}", value):
        raise ValueError("batch-id must use YYYYMMDD format.")
    datetime.strptime(value, "%Y%m%d")
    return value


def upload_file(client, bucket: str, source: Path, key: str) -> None:
    if not source.is_file() or source.stat().st_size <= 0:
        raise FileNotFoundError(f"Missing or empty source file: {source}")
    client.upload_file(
        str(source),
        bucket,
        key,
        ExtraArgs={"ServerSideEncryption": "AES256"},
    )
    print(f"Uploaded s3://{bucket}/{key}")

def verify_uploaded_file(
    client,
    bucket: str,
    source: Path,
    key: str,
) -> None:

    metadata = client.head_object(
        Bucket=bucket,
        Key=key,
    )

    expected_size = source.stat().st_size
    actual_size = metadata.get("ContentLength")

    if actual_size != expected_size:
        raise RuntimeError(
            f"Remote size mismatch for {key}: "
            f"expected {expected_size}, got {actual_size}."
        )

    if metadata.get("ServerSideEncryption") != "AES256":
        raise RuntimeError(
            f"Remote object is not SSE-S3 encrypted: {key}"
        )

    if not metadata.get("VersionId"):
        raise RuntimeError(
            f"Remote object has no S3 VersionId: {key}"
        )

    print(f"Verified s3://{bucket}/{key}")

def main() -> None:
    args = parse_args()
    batch_id = validate_batch_id(args.batch_id)
    dataset_root = args.dataset_root.resolve()

    session = boto3.Session(
        profile_name=args.profile,
        region_name=args.region,
    )
    s3 = session.client("s3")

    uploaded_objects: list[tuple[Path, str]] = []

    if args.upload_lookups:
        for filename in LOOKUP_FILES:
            source = dataset_root / "lookups" / filename
            key = f"landing/lookups/{filename}"
            upload_file(
                s3,
                args.bucket,
                source,
                key,
            )
            uploaded_objects.append((source, key))

    parcel_dir = dataset_root / "parcel_windows"
    parcel_names = args.parcel_file or sorted(
        path.name for path in parcel_dir.glob("*.tsv")
    )
    if not parcel_names:
        raise ValueError("No parcel TSV files were selected.")
    if len(parcel_names) != len(set(parcel_names)):
        raise ValueError("Duplicate --parcel-file values are not allowed.")

    object_keys = []
    for filename in parcel_names:
        if Path(filename).name != filename or not filename.endswith(".tsv"):
            raise ValueError(f"Invalid parcel filename: {filename}")

        source = parcel_dir / filename
        key = (
            f"landing/parcel_windows/run_date={batch_id}/{filename}"
        )
        upload_file(
            s3,
            args.bucket,
            source,
            key,
        )
        uploaded_objects.append((source, key))
        object_keys.append(key)

    for source, key in uploaded_objects:
        verify_uploaded_file(
            s3,
            args.bucket,
            source,
            key
        )

    ready_key = f"control/run_date={batch_id}/_READY.json"
    manifest = {
        "batch_id": batch_id,
        "expected_parcel_keys": object_keys,
    }
    s3.put_object(
        Bucket=args.bucket,
        Key=ready_key,
        Body=(json.dumps(manifest, indent=2) + "\n").encode("utf-8"),
        ContentType="application/json",
        ServerSideEncryption="AES256",
    )
    print(f"Published s3://{args.bucket}/{ready_key}")


if __name__ == "__main__":
    main()
