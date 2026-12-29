# ParcelPulse

ParcelPulse turns overlapping parcel delivery files into governed Databricks Gold marts for carrier performance, delivery SLA coverage, and transportation spend. An Amazon MWAA DAG validates a dated S3 batch, runs the Databricks Lakeflow Job, and publishes a success marker only after the Job passes its quality gate. The demo uses synthetic data.

[Cloud validation case study](orchestration/README.md#cloud-validation-case-study) · [Dashboard](#executive-dashboard) · [Local checks](#local-checks) · [Deployment and cleanup](infra/README.md)

## Verified cloud demo

| Check | Observed result |
|---|---|
| Airflow | All 4 tasks succeeded in one manually triggered MWAA run. |
| Databricks | The run matched the deployed Job and batch parameters, returned `SUCCESS`, and completed its final Quality Gate task. |
| S3 | A versioned `_SUCCESS.json` linked the Airflow run, Databricks run, and batch. |
| AWS cleanup | Terraform destroyed 24 MWAA runtime resources. AWS checks confirmed the MWAA environment and NAT Gateway were absent and the Elastic IP was released. |

The daily `06:00 UTC` schedule was restored and the DAG version was verified in S3 after the demo. The cloud execution evidence above covers the manual trigger.

## Architecture

```text
Synthetic TSV + _READY.json  ->  Amazon S3
                                    |
                                    v
                         Amazon MWAA / Airflow
                    wait -> validate -> run -> publish
                                         |       |
                                         |       +-> S3 _SUCCESS.json
                                         v           after Job success
                               Databricks Lakeflow Job
                     Bronze -> Silver -> Gold -> Governance -> Quality Gate
                                          |
                                          +-> Unity Catalog + AI/BI dashboard
```

Airflow handles scheduling, batch readiness, and cross-system status. Lakeflow Jobs runs the five Databricks notebook tasks. Terraform separates the durable S3 and Databricks foundation from the temporary MWAA environment and networking.

## What the project demonstrates

| Capability | Where to review it |
|---|---|
| Batch contract and cross-system orchestration | [Airflow DAG](orchestration/dags/parcelpulse_mwaa.py) and [READY manifest validator](orchestration/dags/parcelpulse/manifest.py) |
| Incremental ingestion and deterministic deduplication | [Auto Loader and checkpoint handling](src/notebooks/01_bronze_ingestion.py) and [Silver transformation](src/notebooks/02_silver_transformation.py) |
| SLA coverage, carrier metrics, and data quality | [Gold marts](src/notebooks/03_gold_marts.py), [Unity Catalog masks](src/notebooks/04_governance_controls.py), and [13-check Quality Gate](src/notebooks/05_quality_gate.py) |
| Service principal, access control, and environment isolation | [Databricks Bundle targets](databricks.yml), [Lakeflow Job](resources/parcelpulse_job.yml), and [Terraform roots](infra/README.md) |

The Gold marts keep SLA numerators and denominators additive so BI can aggregate rates correctly. Missing delivery promises stay outside the measured SLA population. The transformation uses business days for actual transit and quarantines invalid records with explicit reasons.

## Synthetic demo results

| Environment | Source windows | Landed rows | Unique parcels | DAB result |
|---|---:|---:|---:|---|
| `dev` | 11 | 452,000 | 250,000 | Five-task DAG succeeded |
| `test` | 2 | 71,000 | 54,000 | Five-task DAG succeeded |
| `prod` | Deployment target defined | - | - | Intentionally not released yet |

These are historical Databricks demo results for the `dev` and `test` targets. The `dev` windows intentionally overlap and produce a `1.808x` ratio of landed rows to unique parcels.

## Project evidence

All screenshots below use fully synthetic data and anonymized carrier and service identifiers.

### Executive dashboard

The published AI/BI dashboard summarizes parcel volume, on-time performance, SLA measurement coverage, and transportation spend.

![ParcelPulse executive dashboard](assets/screenshots/dashboard-executive-overview.png)

### Performance analysis

Carrier performance, service-level SLA attainment, and cost-versus-service trade-offs are presented using reusable Gold-layer metrics.

![ParcelPulse performance analysis](assets/screenshots/dashboard-performance-analysis.png)

The carrier-detail view supports month, carrier, and service-level filtering for operational investigation.

![ParcelPulse carrier detail](assets/screenshots/dashboard-carrier-detail.png)

### Lakeflow Jobs orchestration

The five-stage Serverless workflow enforces ordered execution from incremental Bronze ingestion through the final quality gate.

![ParcelPulse Lakeflow Jobs DAG](assets/screenshots/lakeflow-job-dag.png)

### Unity Catalog lineage

Unity Catalog captures the end-to-end dependency graph across reference data, Silver transformations, the parcel fact table, Gold marts, and dashboard consumption.

![ParcelPulse Unity Catalog lineage](assets/screenshots/unity-catalog-lineage.png)

## Pipeline DAG

```text
bronze_ingestion
      |
silver_transformation
      |
gold_marts
      |
governance_controls
      |
quality_gate
```

Every notebook accepts the same `catalog_name` job parameter. The Job also
accepts backward-compatible `source_volume_name` and `batch_id` parameters.
Existing targets continue to use the managed `landing` volume and legacy
checkpoint paths; the `mwaa` target uses the read-only `s3_landing` external
volume and isolated checkpoint state.

## Repository layout

```text
databricks.yml                   Bundle targets and environment variables
resources/parcelpulse_job.yml   Lakeflow Job and task dependencies
src/notebooks/                  Bronze, Silver, Gold, governance, quality gate
orchestration/dags/             MWAA DAG and pure manifest validator
orchestration/requirements/     Airflow provider pins and constraints
infra/bootstrap/                Encrypted versioned Terraform state bucket
infra/foundation/               S3, IAM, secrets, budget, Unity Catalog objects
infra/mwaa-runtime/             Ephemeral VPC, single NAT, and MWAA environment
scripts/upload_s3_batch.py      Upload data first and READY last
tests/                          Manifest and Airflow DAG contract tests
```

Local-only source files, lookup inputs, generated outputs, preparation utilities, assessment notes, credentials, CLI binaries, and DAB state are excluded through `.gitignore`.

## Local checks

From the repository root with Python 3.12:

```shell
python -m unittest tests.test_manifest tests.test_security_contract
```

These tests exercise READY manifest validation and check the repository's security configuration contracts. [GitHub Actions](.github/workflows/static-validation.yml) also compiles Python, validates the three Terraform roots with the backend disabled, and parses the DAG with its pinned Airflow version and providers. The [local Airflow instructions](orchestration/README.md#local-parsing-environment) cover DAG parsing with Docker.

## Bundle workflow

Authenticate with a local Databricks CLI profile or CI workload identity, then run:

```powershell
databricks bundle validate --target dev
databricks bundle deploy --target dev
databricks bundle run parcelpulse_pipeline --target dev
```

Use `--target test` for the isolated integration dataset. Production is intentionally a separate release decision rather than an automatic consequence of a successful development run.

For the S3/MWAA extension, follow [infra/README.md](infra/README.md) and
[orchestration/README.md](orchestration/README.md). Deploy `bootstrap` and
`foundation` first, complete the two-pass Unity Catalog trust setup, deploy the
`mwaa` DAB target, store the OAuth connection and Job ID in Secrets Manager,
and create `mwaa-runtime` only for a short evidence session. Destroy the runtime
afterward so MWAA, NAT Gateway, and public IPv4 charges stop.

The runtime intentionally uses one NAT Gateway for a low-cost portfolio demo.
That is not a highly available topology; a production design should use one NAT
per Availability Zone.

## Dashboard and governance

The published Databricks AI/BI dashboard contains:

- Executive KPI cards for parcel volume, measured SLA volume, on-time rate, and spend.
- Monthly on-time performance and carrier comparisons.
- SLA performance by service level.
- Service cost versus SLA performance.
- A filterable carrier-detail table.

Sensitive dimensional values are masked through reusable Unity Catalog SQL functions. Governance validation queries `information_schema.column_masks` and requires all seven expected mask bindings before the pipeline can succeed.

## Data safety

The public demonstration dataset is fully synthetic and contains no employer records. Data preparation and anonymization tooling is intentionally kept local. De-identification alone is not treated as permission to publish operational data.

## Migration rationale

The original workflow contained valuable business rules but depended on hard-coded workstation paths, pandas memory, row-wise functions, mutable CSV output, and implicit null behavior. The lakehouse implementation preserves the useful domain logic while adding scalable Spark transformations, Delta transactions, observability, lineage, quality enforcement, and repeatable deployment. The detailed source assessment is intentionally retained only in the local project.

## License

This project is licensed under the [MIT License](LICENSE).
