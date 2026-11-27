<#
.SYNOPSIS
    Downloads the Erlang/OTP and RabbitMQ Windows installers bundled by the OrderEvents Setup.exe.

.DESCRIPTION
    Reads Versions.props (single source of truth, owned by the lead) as XML, downloads each
    installer from its official GitHub release URL into prerequisites/ (gitignored), and verifies
    the exact size and SHA256 declared in Versions.props. A file that already matches is not
    downloaded again (idempotent). A mismatching file is deleted and the script fails.

    The Authenticode signature status is reported for information only and never fails the run:
    integrity is guaranteed by the pinned SHA256. Observed on 2026-11-26: both installers are signed
    and Valid (otp_win64_29.1.3.exe: "CN=Ericsson AB"; rabbitmq-server-4.4.1.exe: "CN=VMware, Inc.").
    Neither project documents code signing as a guarantee, so a future unsigned release only warns.

    Compatible with Windows PowerShell 5.1 and PowerShell 7+.

.PARAMETER Force
    Re-download every installer even if a file with the expected hash is already present.

.PARAMETER OutputDirectory
    Destination folder. Defaults to <repo>\prerequisites.

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File tools\Get-Prerequisites.ps1
    powershell -ExecutionPolicy Bypass -File tools\Get-Prerequisites.ps1 -Force
#>
[CmdletBinding()]
param(
    [switch] $Force,
    [string] $OutputDirectory
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$repoRoot = Split-Path -Parent $PSScriptRoot
$versionsFile = Join-Path $repoRoot 'Versions.props'
if (-not $OutputDirectory) { $OutputDirectory = Join-Path $repoRoot 'prerequisites' }

function Get-VersionProperty {
    param([xml] $Props, [string] $Name)
    $node = $Props.SelectSingleNode("/Project/PropertyGroup/$Name")
    if ($null -eq $node -or [string]::IsNullOrWhiteSpace($node.InnerText)) {
        throw "Property '$Name' is missing or empty in $versionsFile."
    }
    return $node.InnerText.Trim()
}

function Get-FileSha256 {
    param([string] $Path)
    # Get-FileHash exists in 5.1 and 7+; lower-case to compare with Versions.props.
    return (Get-FileHash -Algorithm SHA256 -LiteralPath $Path).Hash.ToLowerInvariant()
}

function Test-Prerequisite {
    param([string] $Path, [long] $ExpectedSize, [string] $ExpectedSha256)
    if (-not (Test-Path -LiteralPath $Path -PathType Leaf)) { return $false }
    $size = (Get-Item -LiteralPath $Path).Length
    if ($size -ne $ExpectedSize) { return $false }
    return (Get-FileSha256 -Path $Path) -eq $ExpectedSha256
}

function Invoke-Download {
    param([string] $Url, [string] $Destination)
    $partial = "$Destination.partial"
    if (Test-Path -LiteralPath $partial) { Remove-Item -LiteralPath $partial -Force }

    # Windows PowerShell 5.1 may default to TLS 1.0/1.1, which GitHub rejects.
    if ($PSVersionTable.PSVersion.Major -lt 6) {
        [Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12
    }

    # The progress bar makes Invoke-WebRequest dramatically slower on 5.1.
    $previousProgress = $ProgressPreference
    $ProgressPreference = 'SilentlyContinue'
    try {
        Invoke-WebRequest -Uri $Url -OutFile $partial -UseBasicParsing -MaximumRedirection 10
    }
    catch {
        if (Test-Path -LiteralPath $partial) { Remove-Item -LiteralPath $partial -Force }
        throw "Download failed for $Url : $($_.Exception.Message)"
    }
    finally {
        $ProgressPreference = $previousProgress
    }
    Move-Item -LiteralPath $partial -Destination $Destination -Force
}

if (-not (Test-Path -LiteralPath $versionsFile)) { throw "Versions.props not found at $versionsFile." }
[xml] $props = Get-Content -LiteralPath $versionsFile -Raw

$items = @(
    [pscustomobject]@{
        Name    = 'Erlang/OTP ' + (Get-VersionProperty $props 'ErlangVersion')
        File    = Get-VersionProperty $props 'ErlangInstallerFile'
        Url     = Get-VersionProperty $props 'ErlangInstallerUrl'
        Sha256  = (Get-VersionProperty $props 'ErlangInstallerSha256').ToLowerInvariant()
        Size    = [long] (Get-VersionProperty $props 'ErlangInstallerSize')
    },
    [pscustomobject]@{
        Name    = 'RabbitMQ ' + (Get-VersionProperty $props 'RabbitMqVersion')
        File    = Get-VersionProperty $props 'RabbitMqInstallerFile'
        Url     = Get-VersionProperty $props 'RabbitMqInstallerUrl'
        Sha256  = (Get-VersionProperty $props 'RabbitMqInstallerSha256').ToLowerInvariant()
        Size    = [long] (Get-VersionProperty $props 'RabbitMqInstallerSize')
    }
)

foreach ($item in $items) {
    if ($item.Url -notmatch '^https://github\.com/(erlang/otp|rabbitmq/rabbitmq-server)/releases/download/') {
        throw "Refusing non-official URL for $($item.Name): $($item.Url)"
    }
    if ($item.Sha256 -notmatch '^[0-9a-f]{64}$') { throw "Invalid SHA256 for $($item.Name) in Versions.props." }
}

New-Item -ItemType Directory -Force -Path $OutputDirectory | Out-Null

$results = @()
foreach ($item in $items) {
    $path = Join-Path $OutputDirectory $item.File
    $action = 'present'

    if ($Force -or -not (Test-Prerequisite -Path $path -ExpectedSize $item.Size -ExpectedSha256 $item.Sha256)) {
        if (Test-Path -LiteralPath $path) { Remove-Item -LiteralPath $path -Force }
        Write-Host "Downloading $($item.Name) from $($item.Url)"
        Invoke-Download -Url $item.Url -Destination $path
        $action = 'downloaded'

        $actualSize = (Get-Item -LiteralPath $path).Length
        if ($actualSize -ne $item.Size) {
            Remove-Item -LiteralPath $path -Force
            throw "Size mismatch for $($item.File): expected $($item.Size) bytes, got $actualSize. File deleted."
        }
        $actualHash = Get-FileSha256 -Path $path
        if ($actualHash -ne $item.Sha256) {
            Remove-Item -LiteralPath $path -Force
            throw "SHA256 mismatch for $($item.File): expected $($item.Sha256), got $actualHash. File deleted."
        }
    }
    else {
        Write-Host "$($item.Name): already present with the expected SHA256, skipping download."
    }

    $signature = Get-AuthenticodeSignature -LiteralPath $path
    $signer = if ($signature.SignerCertificate) { $signature.SignerCertificate.Subject } else { '<none>' }
    if ($signature.Status -ne 'Valid') {
        Write-Warning "$($item.File): Authenticode status '$($signature.Status)' (informational; integrity is enforced by SHA256)."
    }

    $results += [pscustomobject]@{
        Prerequisite = $item.Name
        Action       = $action
        File         = $path
        SizeBytes    = $item.Size
        Sha256       = 'OK'
        Authenticode = [string] $signature.Status
        Signer       = $signer
    }
}

$results | Format-List
