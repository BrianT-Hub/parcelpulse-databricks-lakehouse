import sys
import unittest
from pathlib import Path


sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1] / "orchestration" / "dags"),
)

from parcelpulse.manifest import (  # noqa: E402
    ManifestValidationError,
    validate_manifest_document,
)


class ManifestValidationTests(unittest.TestCase):
    batch_id = "20260929"
    key = (
        "landing/parcel_windows/run_date=20260929/"
        "parcel_synthetic_2025-01_to_2025-03.tsv"
    )

    def valid_document(self):
        return {
            "batch_id": self.batch_id,
            "expected_parcel_keys": [self.key],
        }

    @staticmethod
    def head_existing(_key):
        return {"ContentLength": 128}

    def test_accepts_valid_manifest(self):
        result = validate_manifest_document(
            self.valid_document(),
            self.batch_id,
            self.head_existing,
        )
        self.assertEqual(result["object_count"], 1)
        self.assertEqual(result["total_bytes"], 128)

    def test_rejects_missing_object(self):
        with self.assertRaisesRegex(
            ManifestValidationError,
            "does not exist",
        ):
            validate_manifest_document(
                self.valid_document(),
                self.batch_id,
                lambda _key: None,
            )

    def test_rejects_wrong_batch_id(self):
        with self.assertRaisesRegex(
            ManifestValidationError,
            "logical date",
        ):
            validate_manifest_document(
                self.valid_document(),
                "20260930",
                self.head_existing,
            )

    def test_rejects_non_padded_batch_id(self):
        document = self.valid_document()
        document["batch_id"] = "2026929"
        with self.assertRaisesRegex(ManifestValidationError, "YYYYMMDD"):
            validate_manifest_document(
                document,
                self.batch_id,
                self.head_existing,
            )

    def test_rejects_empty_object(self):
        with self.assertRaisesRegex(ManifestValidationError, "empty object"):
            validate_manifest_document(
                self.valid_document(),
                self.batch_id,
                lambda _key: {"ContentLength": 0},
            )

    def test_rejects_non_tsv_object(self):
        document = self.valid_document()
        document["expected_parcel_keys"] = [
            "landing/parcel_windows/run_date=20260929/file.csv"
        ]
        with self.assertRaisesRegex(ManifestValidationError, "extension"):
            validate_manifest_document(
                document,
                self.batch_id,
                self.head_existing,
            )

    def test_rejects_duplicate_keys(self):
        document = self.valid_document()
        document["expected_parcel_keys"] = [self.key, self.key]
        with self.assertRaisesRegex(ManifestValidationError, "duplicate"):
            validate_manifest_document(
                document,
                self.batch_id,
                self.head_existing,
            )


if __name__ == "__main__":
    unittest.main()
