"""Outer orchestration for S3 readiness and the ParcelPulse Lakeflow Job."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from botocore.exceptions import ClientError
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.databricks.operators.databricks import (
    DatabricksRunNowOperator,
)
from airflow.sdk import DAG, Variable, task
from airflow.timetables.trigger import CronTriggerTimetable


from parcelpulse.manifest import (
    ManifestValidationError,
    validate_manifest_document,
)


DAG_ID = "parcelpulse_s3_databricks"
DATA_BUCKET = "{{ var.value.parcelpulse_data_bucket }}"
BATCH_ID = "{{ ds_nodash }}"
READY_KEY = "control/run_date={{ ds_nodash }}/_READY.json"


with DAG(
    dag_id=DAG_ID,
    description="Wait for an S3 batch and run the ParcelPulse Lakeflow Job.",
    schedule=CronTriggerTimetable("0 6 * * *", timezone="UTC"),
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "retry_exponential_backoff": True,
    },
    tags=["parcelpulse", "s3", "databricks", "portfolio"],
) as dag:
    wait_for_ready = S3KeySensor(
        task_id="wait_for_ready",
        aws_conn_id=None,
        bucket_name=DATA_BUCKET,
        bucket_key=READY_KEY,
        deferrable=True,
        poke_interval=60,
        timeout=30 * 60,
    )

    @task(task_id="validate_manifest")
    def validate_manifest_task(batch_id: str, ready_key: str) -> dict:
        bucket_name = Variable.get("parcelpulse_data_bucket")
        s3 = S3Hook(aws_conn_id=None)

        raw_manifest = s3.read_key(
            key=ready_key,
            bucket_name=bucket_name,
        )
        try:
            document = json.loads(raw_manifest)
        except json.JSONDecodeError as exc:
            raise ManifestValidationError(
                f"READY manifest is not valid JSON: {ready_key}"
            ) from exc

        client = s3.get_conn()

        def head_object(key: str):
            try:
                return client.head_object(Bucket=bucket_name, Key=key)
            except ClientError as exc:
                error_code = str(exc.response.get("Error", {}).get("Code", ""))
                if error_code in {"404", "NoSuchKey", "NotFound"}:
                    return None
                raise

        return validate_manifest_document(
            document=document,
            expected_batch_id=batch_id,
            head_object=head_object,
        )

    validated_manifest = validate_manifest_task(BATCH_ID, READY_KEY)

    run_parcelpulse = DatabricksRunNowOperator(
        task_id="run_parcelpulse",
        databricks_conn_id="databricks_default",
        job_id="{{ var.value.parcelpulse_databricks_job_id }}",
        job_parameters={
            "catalog_name": "parcelpulse_mwaa",
            "source_volume_name": "s3_landing",
            "batch_id": BATCH_ID,
        },
        forward_dag_params=False,
        do_xcom_push=True,
        deferrable=True,
        polling_period_seconds=30,
    )

    @task(task_id="publish_success")
    def publish_success_task(
        batch_id: str,
        airflow_run_id: str,
        databricks_run_id: int,
    ) -> dict:
        bucket_name = Variable.get("parcelpulse_data_bucket")
        success_key = f"control/run_date={batch_id}/_SUCCESS.json"
        payload = {
            "batch_id": batch_id,
            "airflow_run_id": airflow_run_id,
            "databricks_run_id": databricks_run_id,
            "completed_at": datetime.now(timezone.utc).isoformat(),
            "status": "SUCCESS",
        }

        S3Hook(aws_conn_id=None).get_conn().put_object(
            Bucket=bucket_name,
            Key=success_key,
            Body=(json.dumps(payload, sort_keys=True) + "\n").encode("utf-8"),
            ContentType="application/json",
            ServerSideEncryption="AES256",
        )
        return {"bucket": bucket_name, "key": success_key}

    publish_success = publish_success_task(
        BATCH_ID,
        "{{ run_id }}",
        run_parcelpulse.output["run_id"],
    )

    wait_for_ready >> validated_manifest >> run_parcelpulse >> publish_success
