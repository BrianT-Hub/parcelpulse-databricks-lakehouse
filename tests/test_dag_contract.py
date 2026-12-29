import os
import re
import sys
import unittest
from datetime import timedelta
from pathlib import Path

from airflow.models import DagBag


class DagContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "false")
        dag_folder = (
            Path(__file__).resolve().parents[1]
            / "orchestration"
            / "dags"
        )
        sys.path.insert(0, str(dag_folder))
        cls.dag_bag = DagBag(
            dag_folder=str(dag_folder),
        )
        cls.dag_source = (
            dag_folder / "parcelpulse_mwaa.py"
        ).read_text(encoding="utf-8")

    def test_dag_imports_without_errors(self):
        self.assertEqual(self.dag_bag.import_errors, {})

    def test_task_graph_matches_cross_system_contract(self):
        dag = self.dag_bag.dags.get("parcelpulse_s3_databricks")
        self.assertIsNotNone(dag)
        self.assertEqual(
            set(dag.task_ids),
            {
                "wait_for_ready",
                "validate_manifest",
                "run_parcelpulse",
                "publish_success",
            },
        )
        self.assertEqual(
            dag.get_task("wait_for_ready").downstream_task_ids,
            {"validate_manifest"},
        )
        self.assertEqual(
            dag.get_task("validate_manifest").downstream_task_ids,
            {"run_parcelpulse"},
        )
        self.assertEqual(
            dag.get_task("run_parcelpulse").downstream_task_ids,
            {"publish_success"},
        )
        self.assertFalse(dag.catchup)
        self.assertEqual(dag.max_active_runs, 1)
        self.assertEqual(dag.timetable.summary, "0 6 * * *")
        self.assertEqual(dag.dagrun_timeout, timedelta(hours=2))
        self.assertEqual(dag.get_task("wait_for_ready").timeout, 30 * 60)
        for task in dag.tasks:
            self.assertEqual(task.retries, 2)

    def test_runtime_ids_come_from_airflow_variables(self):
        self.assertIn("var.value.parcelpulse_data_bucket", self.dag_source)
        self.assertIn("var.value.parcelpulse_databricks_job_id", self.dag_source)
        self.assertNotRegex(self.dag_source, r"AKIA[0-9A-Z]{16}")
        self.assertNotRegex(
            self.dag_source,
            re.compile(r"(?:token|secret)\s*=\s*['\"][^'{]{8,}", re.I),
        )

    def test_success_marker_correlates_airflow_and_databricks_runs(self):
        dag = self.dag_bag.dags["parcelpulse_s3_databricks"]

        self.assertTrue(dag.get_task("run_parcelpulse").do_xcom_push)
        self.assertIn(
            '"airflow_run_id": airflow_run_id',
            self.dag_source,
        )
        self.assertIn(
            '"databricks_run_id": databricks_run_id',
            self.dag_source,
        )
        self.assertIn(
            'run_parcelpulse.output["run_id"]',
            self.dag_source,
        )


if __name__ == "__main__":
    unittest.main()
