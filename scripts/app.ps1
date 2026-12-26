#requires -Version 5.1
param(
    [ValidateSet('start', 'stop')][string]$Action = 'start',
    [switch]$Faults,
    [switch]$Legacy,
    [switch]$DirectEntry
)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'project-runtime.ps1')
. (Join-Path $PSScriptRoot 'compose-context.ps1')
$files = @('compose.yaml', 'deploy/compose.container.yaml', 'deploy/compose.claim-default.yaml')
if ($Legacy) { $files += 'deploy/compose.claim-legacy.yaml' }
if ($DirectEntry -and $Action -eq 'start') { $files += 'deploy/compose.claim-direct.yaml' }
$compose = @(Get-ProjectComposeArguments -ComposeFiles $files) + @('--profile', 'linux')

if ($Action -eq 'stop') {
    $allServices = @(Get-ProjectComposeArguments -ComposeFiles ($files + 'deploy/compose.claim-workers.yaml' + 'deploy/compose.claim-unit-pool.yaml')) + @('--profile', 'linux')
    docker @allServices stop --timeout 45
    exit $LASTEXITCODE
}

$dockerOs = docker info --format '{{.OSType}}'
if ($LASTEXITCODE -ne 0 -or $dockerOs -ne 'linux') {
    throw 'Start Docker Desktop with Linux containers.'
}
& (Join-Path $PSScriptRoot 'setup-local.ps1')
$rendered = docker @compose config --format json app
if ($LASTEXITCODE -ne 0) { throw 'Cannot resolve the application deployment settings.' }
$settings = ($rendered -join "`n" | ConvertFrom-Json).services.app.environment
$brokerDefault = $settings.VF_CLAIM_SQL_DEFAULT -eq 'false'
if ($brokerDefault -and $settings.VF_MESSAGING_ENABLED -eq 'false') {
    throw 'The default Broker route requires VF_MESSAGING_ENABLED=true.'
}
foreach ($module in @('.', 'supplier-simulator')) {
    $exitCode = Invoke-ProjectMaven -MavenArguments @(
        '-f', (Join-Path $module 'pom.xml'), '-Dmaven.test.skip=true', 'clean', 'package'
    )
    if ($exitCode -ne 0) { exit $exitCode }
}

$previousFaults = [Environment]::GetEnvironmentVariable('VF_SUPPLIER_FAULTS_ENABLED', 'Process')
$previousMessaging = [Environment]::GetEnvironmentVariable('VF_MESSAGING_ENABLED', 'Process')
try {
    $env:VF_SUPPLIER_FAULTS_ENABLED = $Faults.IsPresent.ToString().ToLowerInvariant()
    docker @compose up -d --wait --wait-timeout 120 mysql redis supplier-db
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    docker @compose up -d namesrv broker
    try {
        if ($LASTEXITCODE -ne 0) { throw 'Broker startup failed.' }
        & (Join-Path $PSScriptRoot 'mq-bootstrap.ps1') -ComposeFiles $files
    } catch {
        if ($brokerDefault) { throw }
        $env:VF_MESSAGING_ENABLED = 'false'
        Write-Warning "Broker claims are offline. SQL inbox, direct fulfillment and redemption will start. Restart after broker recovery. $($_.Exception.Message)"
    }
    docker @compose build supplier app
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    $services = @('supplier', 'app', 'claim-hot-api', 'claim-inbox-worker')
    if ($DirectEntry) {
        # Free 8080 only after the replacement application has built successfully.
        docker @compose --profile gateway-only stop --timeout 15 gateway
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    }
    if ($Legacy) {
        # Establish Broker and Redis subscriptions before starting the remaining JVMs.
        docker @compose up -d --no-build --wait --wait-timeout 120 supplier app
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        $services = @('claim-hot-api', 'claim-inbox-worker')
    }
    if (!$DirectEntry) { $services += 'gateway' }
    docker @compose up -d --no-build --wait --wait-timeout 180 @services
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    foreach ($url in @('http://localhost:8090/actuator/health', 'http://localhost:8080/actuator/health/readiness')) {
        $deadline = [DateTimeOffset]::UtcNow.AddSeconds(120)
        do {
            try { $ready = (Invoke-RestMethod -Uri $url -TimeoutSec 3).status -eq 'UP' }
            catch { $ready = $false }
            if (!$ready) { Start-Sleep -Milliseconds 500 }
        } while (!$ready -and [DateTimeOffset]::UtcNow -lt $deadline)
        if (!$ready) { throw "Service not ready: $url" }
        Write-Host "$url UP"
    }
} finally {
    [Environment]::SetEnvironmentVariable('VF_SUPPLIER_FAULTS_ENABLED', $previousFaults, 'Process')
    [Environment]::SetEnvironmentVariable('VF_MESSAGING_ENABLED', $previousMessaging, 'Process')
}
