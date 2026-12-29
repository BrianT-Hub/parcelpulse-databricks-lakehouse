"""Validation for the S3 control manifest consumed by the MWAA DAG."""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from datetime import datetime
from typing import Any


class ManifestValidationError(ValueError):
    """Raised when a READY manifest does not satisfy the batch contract."""


HeadObject = Callable[[str], Mapping[str, Any] | None]


def _validate_batch_id(batch_id: object) -> str:
    if not isinstance(batch_id, str) or not re.fullmatch(r"\d{8}", batch_id):
        raise ManifestValidationError("batch_id must be a string in YYYYMMDD format.")

    try:
        datetime.strptime(batch_id, "%Y%m%d")
    except ValueError as exc:
        raise ManifestValidationError(
            "batch_id must be a valid calendar date in YYYYMMDD format."
        ) from exc

    return batch_id


def validate_manifest_document(
    document: object,
    expected_batch_id: str,
    head_object: HeadObject,
) -> dict[str, Any]:
    """Validate one manifest and the S3 objects it declares.

    The callback returns an S3 ``head_object``-shaped mapping or ``None`` when
    the object does not exist. The returned dictionary is safe to put in XCom.
    """

    expected_batch_id = _validate_batch_id(expected_batch_id)

    if not isinstance(document, Mapping):
        raise ManifestValidationError("Manifest root must be a JSON object.")

    actual_batch_id = _validate_batch_id(document.get("batch_id"))
    if actual_batch_id != expected_batch_id:
        raise ManifestValidationError(
            "Manifest batch_id does not match the Airflow logical date: "
            f"expected {expected_batch_id}, received {actual_batch_id}."
        )

    keys = document.get("expected_parcel_keys")
    if not isinstance(keys, list) or not keys:
        raise ManifestValidationError(
            "expected_parcel_keys must be a non-empty JSON array."
        )

    if any(not isinstance(key, str) or not key.strip() for key in keys):
        raise ManifestValidationError(
            "Every expected_parcel_keys entry must be a non-empty string."
        )

    if len(keys) != len(set(keys)):
        raise ManifestValidationError(
            "expected_parcel_keys must not contain duplicate object keys."
        )

    expected_prefix = (
        f"landing/parcel_windows/run_date={expected_batch_id}/"
    )
    total_bytes = 0

    for key in keys:
        if not key.startswith(expected_prefix):
            raise ManifestValidationError(
                f"Object key must be under {expected_prefix}: {key}"
            )
        if not key.endswith(".tsv"):
            raise ManifestValidationError(
                f"Parcel object must have a .tsv extension: {key}"
            )

        metadata = head_object(key)
        if metadata is None:
            raise ManifestValidationError(
                f"Manifest references an object that does not exist: {key}"
            )

        content_length = metadata.get("ContentLength")
        if not isinstance(content_length, int) or content_length <= 0:
            raise ManifestValidationError(
                f"Manifest references an empty object: {key}"
            )
        total_bytes += content_length

    return {
        "batch_id": actual_batch_id,
        "expected_parcel_keys": list(keys),
        "object_count": len(keys),
        "total_bytes": total_bytes,
    }
