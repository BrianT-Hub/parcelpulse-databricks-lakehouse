# ParcelPulse AWS and Databricks infrastructure

The Terraform configuration deliberately separates durable, low-cost resources
from the hourly MWAA and NAT resources.

## Roots

1. `bootstrap` creates the encrypted and versioned remote-state bucket.
2. `foundation` creates the two project buckets, budget, IAM, Secrets Manager
   containers, Databricks service principal, isolated catalog, schemas, and
   volumes. It also publishes the DAG and requirements to the MWAA source
   bucket.
3. `mwaa-runtime` creates the temporary VPC, one cost-optimized NAT gateway,
   and an `mw1.micro` environment.

Copy each `*.example` file to its ignored real filename before running the
corresponding root. Never commit `.tfvars`, state, OAuth secrets, account IDs,
or generated backend files.

Set `uc_master_role_arn` in `infra/foundation/terraform.tfvars` to the Unity
Catalog master role ARN for your AWS partition. The role belongs to Databricks.
Use the principal listed in the [Databricks external location guide](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/s3/s3-external-location-manual).

## Apply order

Run every command from the repository root and review each plan before apply.
The examples assume Terraform 1.16.x, an authenticated AWS CLI identity, and
the Databricks CLI on `PATH` with the profile configured in
`infra/foundation/terraform.tfvars`. Quote each Terraform option containing
`=` when running the examples in PowerShell.

```powershell
terraform '-chdir=infra/bootstrap' init
terraform '-chdir=infra/bootstrap' plan '-out=bootstrap.tfplan'
terraform '-chdir=infra/bootstrap' apply bootstrap.tfplan

# Copy the bootstrap output maps into the two ignored backend.hcl files.
terraform '-chdir=infra/foundation' init '-backend-config=backend.hcl'
terraform '-chdir=infra/foundation' plan '-out=foundation-bootstrap.tfplan'
terraform '-chdir=infra/foundation' apply foundation-bootstrap.tfplan
```

Complete the two-pass trust procedure below before deploying the bundle. Then:

```powershell
$env:BUNDLE_VAR_run_as_service_principal_name = `
  terraform '-chdir=infra/foundation' output -raw databricks_service_principal_application_id

databricks bundle validate --target mwaa --profile parcelpulse
databricks bundle deploy --target mwaa --profile parcelpulse
databricks bundle summary --target mwaa --profile parcelpulse
```

Create the Databricks OAuth client secret interactively, copy the deployed Job
ID from the bundle summary, and inject both with
`scripts/set_airflow_secrets.ps1`. The helper uses temporary files so the OAuth
secret is not placed in Terraform state or directly on the AWS CLI command
line. Create the runtime last:

```powershell
terraform '-chdir=infra/mwaa-runtime' init '-backend-config=backend.hcl'
terraform '-chdir=infra/mwaa-runtime' plan '-out=mwaa-runtime.tfplan'
terraform '-chdir=infra/mwaa-runtime' apply mwaa-runtime.tfplan
```

## Two-pass Unity Catalog trust setup

Unity Catalog generates the storage credential external ID, while the final IAM
trust policy needs that value. The foundation root therefore uses an explicit
two-pass bootstrap:

1. Apply with `uc_external_id = null`. This creates a read-only IAM role and the
   storage credential with validation temporarily skipped.
2. Copy `uc_storage_credential_external_id` from the Terraform output into the
   ignored `terraform.tfvars`.
3. Apply again immediately. Terraform tightens the role trust policy, validates
   the external location, and creates the external volume.

The temporary trust policy can be assumed only by the Databricks Unity Catalog
master role. Do not deploy MWAA or upload data before the second apply succeeds.

## Cost boundary

The single NAT gateway is intentional for this portfolio environment and is not
highly available. A production design should use one NAT per Availability Zone.
After collecting evidence, destroy only `mwaa-runtime`; the buckets, remote
state, and Unity Catalog definitions can remain at low cost.

```powershell
terraform '-chdir=infra/mwaa-runtime' plan -destroy '-out=mwaa-destroy.tfplan'
terraform '-chdir=infra/mwaa-runtime' apply mwaa-destroy.tfplan
```

Confirm in AWS that the MWAA environment, NAT Gateway, and Elastic IP no longer
exist. Bucket versioning means `foundation` will not destroy non-empty buckets
unless `force_destroy_buckets` is explicitly enabled for an intentional final
cleanup.
