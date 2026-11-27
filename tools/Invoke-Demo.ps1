<#
.SYNOPSIS
    End-to-end demo without installer: fan-out to the 3 consumers, then a consumer crash and recovery.

.DESCRIPTION
    1. Starts (or reuses) the Docker demo broker via tools/Start-DemoBroker.ps1 and provisions it.
    2. Builds the solution and starts PublisherApi, Billing, Shipping and Audit as console processes
       (ORDEREVENTS_ROOT = artifacts\demo, so no admin rights are needed).
    3. Fan-out: POST N orders and checks that every consumer processed every MessageId.
    4. Crash: kills Billing (Stop-Process = hard kill, no graceful shutdown), POSTs M more orders,
       shows that orderevents.billing holds them, restarts Billing and checks it caught up with no
       duplicates. Shipping and Audit keep running and are unaffected.
    5. In-flight crash: restarts Billing with the demo switch Billing:SimulateCrashOnOrderAmount=42.00,
       POSTs a 42.00 order, Billing dies before commit/ack, is restarted, and the message is
       redelivered and processed exactly once.
    6. Stops the processes. The broker container is left running (remove it with: docker rm -f orderevents-demo).

    Evidence comes from the services' own CLEF logs ("Processed {EventType} {MessageId} ...")
    and from Audit --report. Exit code 0 = all checks passed, 1 = a check failed.

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File tools\Invoke-Demo.ps1
    powershell -ExecutionPolicy Bypass -File tools\Invoke-Demo.ps1 -Orders 10 -OrdersWhileDown 20 -Recreate
#>
[CmdletBinding()]
param(
    [int] $Orders = 3,
    [int] $OrdersWhileDown = 5,
    [int] $HttpPort = 5080,
    [int] $AmqpPort = 5672,
    [int] $ManagementPort = 15672,
    [switch] $Recreate,
    [switch] $SkipBuild
)

$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$demoRoot = Join-Path $repoRoot 'artifacts\demo'
$script:failures = 0

function Write-Step([string] $text) { Write-Host ''; Write-Host "=== $text" -ForegroundColor Cyan }
function Assert-That([bool] $condition, [string] $text) {
    if ($condition) { Write-Host "  [OK]   $text" -ForegroundColor Green }
    else { Write-Host "  [FAIL] $text" -ForegroundColor Red; $script:failures++ }
}

$services = [ordered]@{
    PublisherApi = 'OrderEvents.PublisherApi'
    Billing      = 'OrderEvents.Consumer.Billing'
    Shipping     = 'OrderEvents.Consumer.Shipping'
    Audit        = 'OrderEvents.Consumer.Audit'
}
$serviceNames = @{
    PublisherApi = 'OrderEvents.PublisherApi'
    Billing      = 'OrderEvents.Billing'
    Shipping     = 'OrderEvents.Shipping'
    Audit        = 'OrderEvents.Audit'
}

function Get-ExePath([string] $project) {
    Join-Path $repoRoot "src\$project\bin\Release\net10.0\win-x64\$project.exe"
}

function Start-Service-Process([string] $key) {
    $exe = Get-ExePath $services[$key]
    $log = Join-Path $demoRoot "console-$key.log"
    Start-Process -FilePath $exe -WorkingDirectory (Split-Path $exe) -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput $log -RedirectStandardError "$log.err"
}

# Message ids processed by a consumer, read from its CLEF log files (one JSON object per line).
function Get-ProcessedIds([string] $key) {
    $dir = Join-Path $demoRoot "logs\$($serviceNames[$key])"
    if (-not (Test-Path $dir)) { return @() }
    $ids = foreach ($file in Get-ChildItem $dir -Filter '*.clef') {
        # FileShare.ReadWrite: the service keeps the file open while we read it.
        $stream = [System.IO.File]::Open($file.FullName, 'Open', 'Read', 'ReadWrite')
        $reader = New-Object System.IO.StreamReader($stream)
        try {
            while (($line = $reader.ReadLine()) -ne $null) {
                if ($line -notlike '*Processed {EventType}*') { continue }
                ($line | ConvertFrom-Json).MessageId
            }
        }
        finally { $reader.Dispose() }
    }
    @($ids)
}

function Wait-Until([scriptblock] $condition, [int] $timeoutSeconds, [string] $what) {
    $deadline = (Get-Date).AddSeconds($timeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        if (& $condition) { return $true }
        Start-Sleep -Milliseconds 500
    }
    Write-Host "  timeout waiting for: $what" -ForegroundColor Yellow
    $false
}

function Send-Order([decimal] $amount) {
    $body = @{ customerId = 'DEMO-' + (Get-Random -Maximum 9999); amount = $amount; currency = 'EUR' } | ConvertTo-Json
    Invoke-RestMethod -Method Post -Uri "http://localhost:$HttpPort/orders" -Body $body -ContentType 'application/json'
}

$processes = @{}
try {
    Write-Step 'Broker (Docker) and provisioning'
    & (Join-Path $PSScriptRoot 'Start-DemoBroker.ps1') -AmqpPort $AmqpPort -ManagementPort $ManagementPort -Recreate:$Recreate
    $env:ORDEREVENTS_ROOT = $demoRoot
    $env:ORDEREVENTS_RabbitMq__AmqpPort = "$AmqpPort"
    $env:ORDEREVENTS_RabbitMq__ManagementPort = "$ManagementPort"
    $env:ORDEREVENTS_PublisherApi__HttpPort = "$HttpPort"
    # Fresh logs and consumer databases, so the counts below refer to this run only.
    Remove-Item -Recurse -Force (Join-Path $demoRoot 'logs'), (Join-Path $demoRoot 'data') -ErrorAction SilentlyContinue

    if (-not $SkipBuild) {
        Write-Step 'Build (Release)'
        dotnet build (Join-Path $repoRoot 'OrderEvents.sln') -c Release --nologo -v quiet
        if ($LASTEXITCODE -ne 0) { throw 'Build failed.' }
    }

    Write-Step 'Starting services as console processes'
    foreach ($key in $services.Keys) { $processes[$key] = Start-Service-Process $key; Write-Host "  $key pid $($processes[$key].Id)" }
    $healthy = Wait-Until {
        try { (Invoke-RestMethod "http://localhost:$HttpPort/health" -TimeoutSec 3).status -eq 'Healthy' } catch { $false }
    } 60 'publisher /health'
    Assert-That $healthy 'PublisherApi /health is Healthy'

    Write-Step "Fan-out: $Orders orders"
    $published = @()
    for ($i = 1; $i -le $Orders; $i++) {
        $r = Send-Order (10 + $i)
        $published += $r.messageId
        Write-Host "  order $($r.orderId) -> MessageId $($r.messageId)"
    }
    foreach ($key in 'Billing', 'Shipping', 'Audit') {
        $ok = Wait-Until { $ids = Get-ProcessedIds $key; @($published | Where-Object { $ids -notcontains $_ }).Count -eq 0 } 30 "$key processed all"
        Assert-That $ok "$key processed all $Orders messages"
    }

    Write-Step "Crash: kill Billing, publish $OrdersWhileDown orders while it is down"
    Stop-Process -Id $processes.Billing.Id -Force
    $processes.Billing.WaitForExit()
    Write-Host "  Billing killed (pid $($processes.Billing.Id))"
    $whileDown = @()
    for ($i = 1; $i -le $OrdersWhileDown; $i++) { $whileDown += (Send-Order (100 + $i)).messageId }
    $othersOk = Wait-Until {
        foreach ($k in 'Shipping', 'Audit') {
            $ids = Get-ProcessedIds $k
            if (@($whileDown | Where-Object { $ids -notcontains $_ }).Count -gt 0) { return $false }
        }
        $true
    } 30 'Shipping and Audit processed the new orders'
    Assert-That $othersOk 'Shipping and Audit kept working while Billing was down'
    $billingIds = Get-ProcessedIds 'Billing'
    Assert-That (@($whileDown | Where-Object { $billingIds -contains $_ }).Count -eq 0) 'Billing processed none of them (it was down)'

    # The management API refreshes queue statistics every ~5 s (collect_statistics_interval),
    # so without this pause 'status' would still show the counts from before the crash.
    Start-Sleep -Seconds 7
    Write-Host "  Queue state while Billing is down (expect billing Ready = $OrdersWhileDown, Cons = 0):"
    dotnet run --project (Join-Path $repoRoot 'src\OrderEvents.Provisioning') -c Release --no-build -- status --management-port $ManagementPort

    Write-Step 'Restart Billing and check it catches up'
    $processes.Billing = Start-Service-Process 'Billing'
    $caughtUp = Wait-Until { $ids = Get-ProcessedIds 'Billing'; @($whileDown | Where-Object { $ids -notcontains $_ }).Count -eq 0 } 60 'Billing caught up'
    Assert-That $caughtUp "Billing received all $OrdersWhileDown messages published while it was down"
    $all = Get-ProcessedIds 'Billing'
    $dupes = @($all | Group-Object | Where-Object Count -gt 1)
    Assert-That ($dupes.Count -eq 0) 'Billing processed every MessageId exactly once'

    Write-Step 'In-flight crash: Billing dies while handling a message (before commit and ack)'
    Stop-Process -Id $processes.Billing.Id -Force
    $processes.Billing.WaitForExit()
    # Demo-only switch (Billing:SimulateCrashOnOrderAmount): FailFast after the invoice INSERT,
    # before commit. Only on the first delivery, so the redelivery after restart succeeds.
    $env:ORDEREVENTS_Billing__SimulateCrashOnOrderAmount = '42.00'
    $processes.Billing = Start-Service-Process 'Billing'
    Remove-Item Env:ORDEREVENTS_Billing__SimulateCrashOnOrderAmount
    Start-Sleep -Seconds 3
    $crashId = (Send-Order 42.00).messageId
    $died = $processes.Billing.WaitForExit(30000)
    Assert-That $died 'Billing crashed while processing the 42.00 order'
    $billingIds = Get-ProcessedIds 'Billing'
    Assert-That ($billingIds -notcontains $crashId) 'The crashed message was not recorded as processed (transaction rolled back)'
    $processes.Billing = Start-Service-Process 'Billing'
    $redelivered = Wait-Until { (Get-ProcessedIds 'Billing') -contains $crashId } 60 'Billing processed the redelivered message'
    Assert-That $redelivered 'After restart the unacked message was redelivered and processed'
    $dupes = @(Get-ProcessedIds 'Billing' | Group-Object | Where-Object Count -gt 1)
    Assert-That ($dupes.Count -eq 0) 'Still no MessageId processed twice'

    Write-Step 'Audit report (read-only, from the Audit SQLite database)'
    & (Get-ExePath $services.Audit) --report --last 5
}
finally {
    Write-Step 'Stopping services'
    foreach ($p in $processes.Values) { if ($p -and -not $p.HasExited) { Stop-Process -Id $p.Id -Force } }
    Remove-Item Env:ORDEREVENTS_RabbitMq__AmqpPort, Env:ORDEREVENTS_RabbitMq__ManagementPort, Env:ORDEREVENTS_PublisherApi__HttpPort -ErrorAction SilentlyContinue
}

Write-Host ''
if ($script:failures -eq 0) { Write-Host 'DEMO PASSED' -ForegroundColor Green; exit 0 }
Write-Host "DEMO FAILED: $script:failures check(s) failed. Logs: $demoRoot\logs" -ForegroundColor Red
exit 1
