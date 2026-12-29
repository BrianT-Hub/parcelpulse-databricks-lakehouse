[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$DatabricksHost,

    [Parameter(Mandatory = $true)]
    [string]$ClientId,

    [Parameter(Mandatory = $true)]
    [string]$DatabricksJobId,

    [string]$Region = "us-east-1",
    [string]$ConnectionSecretId = "airflow/connections/databricks_default",
    [string]$JobIdSecretId = "airflow/variables/parcelpulse_databricks_job_id"
)

$ErrorActionPreference = "Stop"

if (-not (Get-Command aws -ErrorAction SilentlyContinue)) {
    throw "AWS CLI was not found on PATH."
}

$secureClientSecret = Read-Host `
    -Prompt "Databricks service-principal OAuth client secret" `
    -AsSecureString
$secretPointer = [Runtime.InteropServices.Marshal]::SecureStringToBSTR(
    $secureClientSecret
)
$connectionFile = [IO.Path]::GetTempFileName()
$jobIdFile = [IO.Path]::GetTempFileName()
$connectionFileUri = "file://$connectionFile"
$jobIdFileUri = "file://$jobIdFile"

try {
    $plainClientSecret = [Runtime.InteropServices.Marshal]::PtrToStringBSTR(
        $secretPointer
    )
    $connection = @{
        conn_type = "databricks"
        host      = $DatabricksHost.TrimEnd("/")
        login     = $ClientId
        password  = $plainClientSecret
        extra     = '{"service_principal_oauth":true}'
    } | ConvertTo-Json -Compress

    [IO.File]::WriteAllText(
        $connectionFile,
        $connection,
        [Text.UTF8Encoding]::new($false)
    )
    [IO.File]::WriteAllText(
        $jobIdFile,
        $DatabricksJobId,
        [Text.UTF8Encoding]::new($false)
    )

    $connectionArguments = @(
        "secretsmanager",
        "put-secret-value",
        "--secret-id", $ConnectionSecretId,
        "--secret-string", $connectionFileUri,
        "--region", $Region
    )
    & aws @connectionArguments | Out-Null
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to store the Databricks Airflow connection."
    }

    $jobIdArguments = @(
        "secretsmanager",
        "put-secret-value",
        "--secret-id", $JobIdSecretId,
        "--secret-string", $jobIdFileUri,
        "--region", $Region
    )
    & aws @jobIdArguments | Out-Null
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to store the Databricks Job ID variable."
    }

    Write-Host "Airflow connection and Job ID were stored in Secrets Manager."
}
finally {
    $plainClientSecret = $null
    if ($secretPointer -ne [IntPtr]::Zero) {
        [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($secretPointer)
    }
    Remove-Item -LiteralPath $connectionFile -Force -ErrorAction SilentlyContinue
    Remove-Item -LiteralPath $jobIdFile -Force -ErrorAction SilentlyContinue
}
