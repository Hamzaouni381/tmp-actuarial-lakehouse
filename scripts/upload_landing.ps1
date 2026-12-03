# Upload the pipeline inputs to the Unity Catalog volume <catalog>.landing.files:
#   raw/          <- data/raw/*.csv           (the 5 extracts read by bronze)
#   sas_outputs/  <- sas_legacy/outputs/*.csv (SAS reference results for non-regression)
# READ-ONLY on the local folders: they are only copied FROM.
# Needs: `databricks bundle deploy` done once (it creates the volume) and a CLI profile.
#
# Usage (repo root):  .\scripts\upload_landing.ps1 [-DbProfile "<profile>"] [-Catalog workspace]

param(
    [string]$DbProfile = $env:DATABRICKS_CONFIG_PROFILE,
    [string]$Catalog = "workspace"
)
$ErrorActionPreference = "Stop"

$volume = "dbfs:/Volumes/$Catalog/landing/files"
$profileArgs = if ($DbProfile) { @("--profile", $DbProfile) } else { @() }

# `fs cp` does not create the target folder: create both first (no-op when they exist)
foreach ($folder in @("raw", "sas_outputs")) {
    databricks fs mkdir "$volume/$folder" @profileArgs
    if ($LASTEXITCODE -ne 0) { throw "cannot create $volume/$folder" }
}

foreach ($table in @("insured", "policies", "premiums", "claims", "mortality_table")) {
    databricks fs cp --overwrite "data/raw/$table.csv" "$volume/raw/$table.csv" @profileArgs
    if ($LASTEXITCODE -ne 0) { throw "upload of $table.csv failed" }
}
databricks fs cp --recursive --overwrite "sas_legacy/outputs" "$volume/sas_outputs" @profileArgs
if ($LASTEXITCODE -ne 0) { throw "upload of the SAS outputs failed" }

Write-Host "`nVolume content:"
databricks fs ls "$volume/raw" @profileArgs
databricks fs ls "$volume/sas_outputs" @profileArgs
