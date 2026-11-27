<#
.SYNOPSIS
    Starts a disposable RabbitMQ broker in Docker for development and demos, then provisions it.

.DESCRIPTION
    - Runs rabbitmq:<RabbitMqVersion major.minor>-management (version read from Versions.props),
      AMQP and management ports bound to 127.0.0.1 only.
    - The bootstrap admin password is random and never printed or written by this script. Docker
      keeps it in the container configuration (visible with `docker inspect`): acceptable for a
      disposable demo broker, never for a real one. Provisioning then creates
      'orderevents-admin' and the service users and stores their passwords as DPAPI .cred files
      under the demo root (ORDEREVENTS_ROOT), readable by the current user only.
    - Not for production: on an installed machine the broker is the Windows service installed by Setup.exe.

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File tools\Start-DemoBroker.ps1
    powershell -ExecutionPolicy Bypass -File tools\Start-DemoBroker.ps1 -Recreate -Consumers billing,audit
#>
[CmdletBinding()]
param(
    [int] $AmqpPort = 5672,
    [int] $ManagementPort = 15672,
    [string[]] $Consumers = @('billing', 'shipping', 'audit'),
    [string] $ContainerName = 'orderevents-demo',
    [string] $DemoRoot = (Join-Path $PSScriptRoot '..\artifacts\demo'),
    [switch] $Recreate
)

$ErrorActionPreference = 'Stop'
$repoRoot = Resolve-Path (Join-Path $PSScriptRoot '..')

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    throw 'Docker CLI not found. Install Docker Desktop (Linux containers) or use an installed broker.'
}

[xml] $versions = Get-Content (Join-Path $repoRoot 'Versions.props')
$rabbitVersion = $versions.Project.PropertyGroup.RabbitMqVersion
$imageTag = ($rabbitVersion -split '\.')[0..1] -join '.'
$image = "rabbitmq:$imageTag-management"

$DemoRoot = [System.IO.Path]::GetFullPath($DemoRoot)
New-Item -ItemType Directory -Force -Path $DemoRoot | Out-Null
$env:ORDEREVENTS_ROOT = $DemoRoot

$existing = docker ps -a --filter "name=^/$ContainerName$" --format '{{.Names}}'
if ($existing -and $Recreate) {
    Write-Host "Removing existing container $ContainerName"
    docker rm -f $ContainerName | Out-Null
    # Old .cred files belong to the deleted broker; provisioning would otherwise try them first.
    Remove-Item -Recurse -Force (Join-Path $DemoRoot 'secrets') -ErrorAction SilentlyContinue
    $existing = $null
}

$bootstrapUser = 'demo-bootstrap'
$env:OE_DEMO_BOOTSTRAP_PW = $null
if (-not $existing) {
    $bytes = New-Object byte[] 24
    [System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
    $env:OE_DEMO_BOOTSTRAP_PW = [Convert]::ToBase64String($bytes).Replace('+', 'A').Replace('/', 'B')
    Write-Host "Starting $image as $ContainerName (AMQP 127.0.0.1:$AmqpPort, management 127.0.0.1:$ManagementPort)"
    # Passing -e NAME without a value makes Docker read the value from this process environment,
    # so the password never appears on a command line.
    $env:RABBITMQ_DEFAULT_USER = $bootstrapUser
    $env:RABBITMQ_DEFAULT_PASS = $env:OE_DEMO_BOOTSTRAP_PW
    docker run -d --name $ContainerName `
        -e RABBITMQ_DEFAULT_USER -e RABBITMQ_DEFAULT_PASS `
        -p "127.0.0.1:${AmqpPort}:5672" -p "127.0.0.1:${ManagementPort}:15672" `
        $image | Out-Null
    Remove-Item Env:RABBITMQ_DEFAULT_PASS, Env:RABBITMQ_DEFAULT_USER
}
elseif (-not (docker ps --filter "name=^/$ContainerName$" --format '{{.Names}}')) {
    docker start $ContainerName | Out-Null
}

Write-Host 'Waiting for the management API...'
$deadline = (Get-Date).AddMinutes(2)
do {
    Start-Sleep -Seconds 2
    try {
        $null = Invoke-WebRequest -UseBasicParsing -Uri "http://127.0.0.1:$ManagementPort/" -TimeoutSec 3
        $ready = $true
    }
    catch { $ready = $false }
} until ($ready -or (Get-Date) -gt $deadline)
if (-not $ready) { throw "Broker did not become ready within 2 minutes. Check: docker logs $ContainerName" }
# The management listener starts slightly before the AMQP listener and the default user.
Start-Sleep -Seconds 3

$provisionArgs = @('run', '--project', (Join-Path $repoRoot 'src\OrderEvents.Provisioning'), '--',
    'provision', '--amqp-port', $AmqpPort, '--management-port', $ManagementPort,
    '--consumers', ($Consumers -join ','), '--accounts', 'current-user')
if ($env:OE_DEMO_BOOTSTRAP_PW) {
    $provisionArgs += @('--admin-user', $bootstrapUser, '--admin-password-env', 'OE_DEMO_BOOTSTRAP_PW')
}
& dotnet @provisionArgs
$exit = $LASTEXITCODE
Remove-Item Env:OE_DEMO_BOOTSTRAP_PW -ErrorAction SilentlyContinue
if ($exit -ne 0) { throw "Provisioning failed with exit code $exit (see docs/PLAN.md section 3.4)." }

Write-Host ''
Write-Host "Broker ready. ORDEREVENTS_ROOT=$DemoRoot"
Write-Host "Dashboard: http://localhost:$ManagementPort (create a read-only user with: dotnet run --project src/OrderEvents.Provisioning -- support-user --name <name> --show-password)"
