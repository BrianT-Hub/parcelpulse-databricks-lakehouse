import re
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


class SecurityContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.foundation_s3 = (
            ROOT / "infra" / "foundation" / "s3.tf"
        ).read_text(encoding="utf-8")
        cls.databricks_iam = (
            ROOT / "infra" / "foundation" / "databricks.tf"
        ).read_text(encoding="utf-8")
        cls.mwaa_iam = (
            ROOT / "infra" / "mwaa-runtime" / "iam.tf"
        ).read_text(encoding="utf-8")
        cls.requirements = (
            ROOT / "orchestration" / "requirements" / "requirements.txt"
        ).read_text(encoding="utf-8")

    def test_data_buckets_are_private_versioned_and_encrypted(self):
        for required_fragment in (
            "block_public_acls       = true",
            "block_public_policy     = true",
            "ignore_public_acls      = true",
            "restrict_public_buckets = true",
            'sse_algorithm = "AES256"',
            'status = "Enabled"',
        ):
            self.assertIn(required_fragment, self.foundation_s3)

    def test_s3_policies_do_not_use_wildcard_actions(self):
        combined = self.databricks_iam + self.mwaa_iam
        self.assertNotIn('"s3:*"', combined)
        self.assertNotIn('"secretsmanager:*"', combined)

    def test_mwaa_writes_only_control_markers(self):
        write_statement = re.search(
            r'statement\s*\{\s*sid\s*=\s*"WriteControlMarkers"'
            r"(?P<body>.*?)^\s*\}",
            self.mwaa_iam,
            re.MULTILINE | re.DOTALL,
        )

        self.assertIsNotNone(write_statement)
        write_body = write_statement.group("body")
        self.assertIn('"s3:PutObject"', write_body)
        self.assertIn("/control/*", write_body)
        self.assertNotIn("/landing/parcel_windows/*", write_body)
        self.assertEqual(self.mwaa_iam.count('"s3:PutObject"'), 1)

    def test_mwaa_secret_access_uses_named_foundation_outputs(self):
        for output_name in (
            "databricks_connection_secret_arn",
            "data_bucket_variable_secret_arn",
            "job_id_variable_secret_arn",
        ):
            self.assertIn(
                f"outputs.{output_name}",
                self.mwaa_iam,
            )

    def test_airflow_provider_versions_match_official_constraints(self):
        self.assertIn("constraints-3.3.1/constraints-3.12.txt", self.requirements)
        self.assertIn(
            "apache-airflow-providers-amazon==9.34.0",
            self.requirements,
        )
        self.assertIn(
            "apache-airflow-providers-databricks==7.18.1",
            self.requirements,
        )


if __name__ == "__main__":
    unittest.main()
