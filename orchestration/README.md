# ParcelPulse Airflow orchestration

This directory contains the outer orchestration layer for the S3-backed
ParcelPulse pipeline. Airflow waits for a dated READY manifest, validates the
declared objects, triggers the existing Databricks multi-task Job, and writes a
SUCCESS marker only after the Databricks quality gate succeeds.

## Cloud validation case study

**Goal.** Verify that a synthetic parcel batch can move from S3 through a temporary Amazon MWAA environment and a Databricks Lakeflow Job, and leave a traceable completion marker in S3. The [Airflow DAG](dags/parcelpulse_mwaa.py) owns batch readiness and completion. [Lakeflow Jobs](../resources/parcelpulse_job.yml) owns the five notebook tasks.

### Troubleshooting and verification

| Symptom | How it was diagnosed and resolved |
|---|---|
| Terraform did not save the initial plan and previewed an unexpected service principal update. | The speculative plan had no output artifact and showed `workspace_access` changing from true to false. A new plan was saved from the foundation root. Its JSON showed exactly two scoped creates, the controlled workspace directory and its permissions, with 0 changes and 0 destroys. The service principal was a no-op and workspace access remained true. |
| The Databricks Job needed notebook files the runtime identity could read. | A directory ACL check confirmed the runtime could read the controlled workspace folder. The bundle moved notebook files there and kept bundle state in the deployer's workspace home. Plan and live checks verified the existing Job binding, runtime `run_as`, and `CAN_MANAGE_RUN` grant. All five notebook paths resolved and inherited read access. |
| The Secrets Manager connection matched the intended service principal, but token requests returned OAuth `403 access_denied`. | The server response identified a mismatch between the requested scope and the candidate credential's grants. The replacement was tested for token issuance and read access to the deployed Job before updating the stored connection. The same checks passed against the stored connection, followed by a successful Job launch from MWAA. |

### Evidence from the manual run

| System | What was checked |
|---|---|
| Amazon MWAA | The environment reached `AVAILABLE`, the DAG loaded with zero import errors, and the manual run finished with all four tasks successful: `wait_for_ready`, `validate_manifest`, `run_parcelpulse`, and `publish_success`. |
| Databricks | The run matched the deployed Job and the batch parameters. Its result was `SUCCESS` and its [final Quality Gate](../src/notebooks/05_quality_gate.py) task succeeded. A prior independent Databricks repair reported 13/13 checks, including measured-status balance and two Gold mart reconciliation checks. |
| Amazon S3 | The batch's `_SUCCESS.json` had a VersionId. Its Airflow run ID, Databricks run ID, and batch ID correlated the three records. The [DAG](dags/parcelpulse_mwaa.py) writes these fields after the Databricks operator succeeds. |
| Terraform and AWS | The reviewed destroy plan contained only 24 runtime deletions. The apply reported 24 destroyed. Separate AWS checks confirmed MWAA and the NAT Gateway were absent and the Elastic IP was released. The [durable foundation](../infra/README.md#roots) was retained. |

The test used a temporary manual-only schedule and an explicit Airflow logical date aligned to the S3 batch ID. After the runtime cleanup, the daily `06:00 UTC` cron was restored. The published S3 DAG object's SHA-256 matched the restored local DAG and the object had a VersionId. The observed run used the manual trigger.

## Runtime contract

Airflow reads these values from its Secrets Manager backend:

| Name | Type | Purpose |
|---|---|---|
| `parcelpulse_data_bucket` | Airflow Variable | S3 bucket containing landing and control prefixes |
| `parcelpulse_databricks_job_id` | Airflow Variable | DAB-deployed `mwaa` target Job ID |
| `databricks_default` | Airflow Connection | Databricks service-principal OAuth connection |

The schedule is `06:00 UTC`, catchup is disabled, and only one DAG run may be
active. Both waits use deferrable execution so the micro environment does not
hold a worker slot while S3 or Databricks is doing the work.

## Local parsing environment

After installing Docker Desktop with WSL2 support:

```powershell
docker compose --file orchestration/docker-compose.yml up --build
```

The local UI is available at `http://localhost:8080`. Use the container to
check DAG parsing. An end-to-end run requires AWS and Databricks connections.

## Batch publisher

The uploader sends data objects before publishing READY. From the repository
root, install the uploader dependencies and supply a local synthetic dataset.
The path and filenames below are examples for the input layout:

```powershell
python -m pip install -r scripts/requirements.txt
python scripts/upload_s3_batch.py `
  --dataset-root outputs/synthetic_portfolio_dataset `
  --bucket YOUR_DATA_BUCKET `
  --batch-id 20260929 `
  --upload-lookups `
  --parcel-file parcel_synthetic_2025-01_to_2025-03.tsv
```

The manifest validator rejects a wrong batch ID, a key outside the dated
prefix, duplicate keys, non-TSV files, missing objects, and zero-byte objects.
Only a successful Databricks run—including the final 13-check quality gate—can
reach `publish_success`.

## Secret injection

After creating a Databricks service-principal OAuth secret and deploying the
`mwaa` bundle target, run:

```powershell
./scripts/set_airflow_secrets.ps1 `
  -DatabricksHost "https://YOUR-WORKSPACE.cloud.databricks.com" `
  -ClientId "SERVICE-PRINCIPAL-APPLICATION-ID" `
  -DatabricksJobId "DATABRICKS-JOB-ID"
```

The script prompts securely for the OAuth client secret. Do not paste the
secret into `.tfvars`, shell history, screenshots, or evidence files.
