<#
.SYNOPSIS
  Deploys the Risk Mesh "Fraud" notebooks into Microsoft Fabric via the REST API
  (no Git integration required). Creates each notebook if missing, or updates its
  definition if it already exists. Runs under YOUR Fabric login.

.PREREQUISITES
  - Azure CLI (`az`) installed and logged in:  az login
    (or the Az PowerShell module; the script falls back to Connect-AzAccount)
  - You are a Member/Admin of the target workspace.

.USAGE
  pwsh ./fabric/deploy/deploy_rm_fraud.ps1
#>

$ErrorActionPreference = "Stop"

# --- Config -------------------------------------------------------------
$WorkspaceId = "43b0f67c-7504-4496-8660-6f88f8bbaf95"   # DataEngineeringFabricPOC
$ApiBase     = "https://api.fabric.microsoft.com/v1"
$RepoRoot    = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)   # .../filess
$SourceDir   = Join-Path $RepoRoot "fabric_workspace"                  # *.Notebook folders

# --- Acquire a Fabric access token --------------------------------------
function Get-FabricToken {
    try {
        $t = az account get-access-token --resource "https://api.fabric.microsoft.com" 2>$null | ConvertFrom-Json
        if ($t.accessToken) { return $t.accessToken }
    } catch { }
    try {
        Import-Module Az.Accounts -ErrorAction Stop
        if (-not (Get-AzContext)) { Connect-AzAccount | Out-Null }
        return (Get-AzAccessToken -ResourceUrl "https://api.fabric.microsoft.com").Token
    } catch {
        throw "Could not obtain a Fabric token. Run 'az login' first, or install the Az.Accounts module."
    }
}

$token   = Get-FabricToken
$headers = @{ Authorization = "Bearer $token"; "Content-Type" = "application/json" }

function B64($path) {
    [Convert]::ToBase64String([IO.File]::ReadAllBytes($path))
}

# --- Map existing notebooks (name -> id) so re-runs update, not duplicate
$existing = @{}
$resp = Invoke-RestMethod -Method Get -Headers $headers -Uri "$ApiBase/workspaces/$WorkspaceId/notebooks"
foreach ($n in $resp.value) { $existing[$n.displayName] = $n.id }

# --- Poll a long-running operation to completion ------------------------
function Wait-LRO($response) {
    $opUrl = $response.Headers["Location"]
    if (-not $opUrl) { return }
    do {
        Start-Sleep -Seconds 3
        $op = Invoke-RestMethod -Method Get -Headers $headers -Uri $opUrl
    } while ($op.status -in @("NotStarted", "Running"))
    if ($op.status -ne "Succeeded") { throw "Operation failed: $($op | ConvertTo-Json -Depth 6)" }
}

# --- Deploy each notebook folder ----------------------------------------
$folders = Get-ChildItem -Path $SourceDir -Directory -Filter "*.Notebook"
Write-Host "Deploying $($folders.Count) notebooks to workspace $WorkspaceId`n"

foreach ($f in $folders) {
    $contentPath  = Join-Path $f.FullName "notebook-content.py"
    $platformPath = Join-Path $f.FullName ".platform"
    $platform     = Get-Content $platformPath -Raw | ConvertFrom-Json
    $name         = $platform.metadata.displayName

    $parts = @(
        @{ path = "notebook-content.py"; payload = (B64 $contentPath);  payloadType = "InlineBase64" },
        @{ path = ".platform";           payload = (B64 $platformPath); payloadType = "InlineBase64" }
    )
    $definition = @{ format = "fabricGitSource"; parts = $parts }

    if ($existing.ContainsKey($name)) {
        $id  = $existing[$name]
        $body = @{ definition = $definition } | ConvertTo-Json -Depth 12
        $r = Invoke-WebRequest -Method Post -Headers $headers -Body $body `
             -Uri "$ApiBase/workspaces/$WorkspaceId/notebooks/$id/updateDefinition"
        Wait-LRO $r
        Write-Host "  updated  $name"
    } else {
        $body = @{ displayName = $name; definition = $definition } | ConvertTo-Json -Depth 12
        $r = Invoke-WebRequest -Method Post -Headers $headers -Body $body `
             -Uri "$ApiBase/workspaces/$WorkspaceId/notebooks"
        Wait-LRO $r
        Write-Host "  created  $name"
    }
}

Write-Host "`nDone. Open rm_fraud_06_orchestrator in Fabric and Run all."
