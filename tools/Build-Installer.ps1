<#
.SYNOPSIS
    Builds the OrderEvents installer: self-contained publish of the 5 executables, the MSI and Setup.exe.

.DESCRIPTION
    1. Checks that src/OrderEvents.Setup/Package/ServiceSids.wxi matches the service SIDs derived from the
       service names (S-1-5-80-<SHA-1 of the upper-case name>, same algorithm as `sc.exe showsid`).
    2. dotnet publish (Release, win-x64, self-contained, single file) of PublisherApi, the three consumers
       and Provisioning into artifacts\publish\<ProjectName>\.
    3. Builds src/OrderEvents.Setup/Package (MSI), then runs tools/Get-Prerequisites.ps1 (idempotent,
       SHA256-verified) and builds src/OrderEvents.Setup/Bundle (Setup.exe).
    Outputs: artifacts\installer\ (OrderEvents.Package.msi, OrderEvents.Setup.exe, *.wixpdb).

    The Setup projects are not in OrderEvents.sln on purpose (the bundle needs the downloaded
    prerequisites). Building does not need admin rights; running the result does.

.PARAMETER Configuration
    Build configuration (default Release).

.PARAMETER SkipPublish
    Reuse the existing artifacts\publish output.

.PARAMETER PackageOnly
    Build only the MSI (no prerequisites download, no bundle).

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File tools\Build-Installer.ps1
#>
[CmdletBinding()]
param(
    [string] $Configuration = 'Release',
    [switch] $SkipPublish,
    [switch] $PackageOnly
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$repoRoot = Split-Path -Parent $PSScriptRoot
$artifacts = Join-Path $repoRoot 'artifacts'
$publishRoot = Join-Path $artifacts 'publish'
$installerOut = Join-Path $artifacts 'installer'
$setupRoot = Join-Path $repoRoot 'src\OrderEvents.Setup'

# Project directory -> Windows service name (null = not a service). Names from OrderEvents.Contracts.ServiceNames.
$projects = [ordered]@{
    'OrderEvents.PublisherApi'      = 'OrderEvents.PublisherApi'
    'OrderEvents.Consumer.Billing'  = 'OrderEvents.Billing'
    'OrderEvents.Consumer.Shipping' = 'OrderEvents.Shipping'
    'OrderEvents.Consumer.Audit'    = 'OrderEvents.Audit'
    'OrderEvents.Provisioning'      = $null
}

function Invoke-Native {
    param([string] $FilePath, [string[]] $Arguments)
    Write-Host ">> $FilePath $($Arguments -join ' ')"
    & $FilePath @Arguments
    if ($LASTEXITCODE -ne 0) { throw "'$FilePath' failed with exit code $LASTEXITCODE." }
}

function Get-ServiceSid {
    param([string] $ServiceName)
    $bytes = [Text.Encoding]::Unicode.GetBytes($ServiceName.ToUpperInvariant())
    $sha1 = [Security.Cryptography.SHA1]::Create()
    try { $hash = $sha1.ComputeHash($bytes) } finally { $sha1.Dispose() }
    $parts = for ($i = 0; $i -lt 20; $i += 4) { [BitConverter]::ToUInt32($hash, $i) }
    return 'S-1-5-80-' + ($parts -join '-')
}

# 1. Service SIDs used in the folder ACLs must match the service names.
$sidFile = Join-Path $setupRoot 'Package\ServiceSids.wxi'
$sidText = Get-Content -LiteralPath $sidFile -Raw
$sidVariables = @{ 'OrderEvents.PublisherApi' = 'SidPublisherApi'; 'OrderEvents.Billing' = 'SidBilling'; 'OrderEvents.Shipping' = 'SidShipping'; 'OrderEvents.Audit' = 'SidAudit' }
foreach ($service in $sidVariables.Keys) {
    $expected = Get-ServiceSid $service
    $variable = $sidVariables[$service]
    if ($sidText -notmatch "define\s+$variable\s*=\s*`"([^`"]+)`"") { throw "$variable not found in $sidFile." }
    if ($Matches[1] -ne $expected) { throw "$sidFile is out of date: $variable is $($Matches[1]), expected $expected for service $service." }
}
Write-Host 'Service SIDs in ServiceSids.wxi are up to date.'

# 2. Self-contained single-file publish of every executable.
if (-not $SkipPublish) {
    foreach ($project in $projects.Keys) {
        $projectFile = Join-Path $repoRoot "src\$project\$project.csproj"
        if (-not (Test-Path -LiteralPath $projectFile)) { throw "Project not found: $projectFile" }
        $out = Join-Path $publishRoot $project
        if (Test-Path -LiteralPath $out) { Remove-Item -LiteralPath $out -Recurse -Force }
        Invoke-Native 'dotnet' @('publish', $projectFile, '-c', $Configuration, '-r', 'win-x64', '--self-contained', 'true',
            '-p:PublishSingleFile=true', '-o', $out, '-nologo')
        $exe = Join-Path $out "$project.exe"
        if (-not (Test-Path -LiteralPath $exe)) { throw "Publish did not produce $exe." }
    }
}

# 3. MSI, prerequisites, bundle.
$commonArgs = @('-c', $Configuration, "-p:ArtifactsDir=$artifacts\", '-nologo')
Invoke-Native 'dotnet' (@('build', (Join-Path $setupRoot 'Package\OrderEvents.Package.wixproj')) + $commonArgs)

if (-not $PackageOnly) {
    & (Join-Path $PSScriptRoot 'Get-Prerequisites.ps1')
    Invoke-Native 'dotnet' (@('build', (Join-Path $setupRoot 'Bundle\OrderEvents.Bundle.wixproj')) + $commonArgs)
}

Write-Host ''
Write-Host 'Installer outputs:'
Get-ChildItem -LiteralPath $installerOut -File |
    Where-Object { $_.Extension -in '.msi', '.exe' } |
    Select-Object Name, @{ Name = 'SizeMB'; Expression = { [math]::Round($_.Length / 1MB, 1) } }, FullName |
    Format-Table -AutoSize | Out-String -Width 200 | Write-Host
