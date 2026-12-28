# 常规测试及消息、恢复、修复专项测试入口。
param([ValidateSet('Core', 'Messaging', 'Recovery', 'Repair', 'BusinessDay', 'Login',
    'SqlRecovery', 'SqlArchive', 'BrokerRecovery', 'BrokerLoad', 'StoredUpgrade', 'SupplierBacklog', 'Reconciliation')][string]$Suite = 'Core')

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'lib/project-runtime.ps1')
$projectRoot = Get-VfProjectRoot

if ($Suite -eq 'SqlArchive') {
    $retention = & (Join-Path $PSScriptRoot 'checks/test-backup-policy.ps1')
    if ($retention.result -ne 'PASS') { throw 'Retention checks failed.' }
    $report = & (Join-Path $PSScriptRoot 'checks/test-sql-offsite.ps1')
    if ($report.result -ne 'PASS' -or $report.offsite.result -ne 'PASS' -or !$report.timing) { throw 'Archive drill failed.' }
    $report | Add-Member -NotePropertyName retention -NotePropertyValue $retention
    $null = New-Item -ItemType Directory -Force -Path (Join-Path $projectRoot 'target')
    $path = Join-Path $projectRoot 'target/sql-archive.json'
    $report | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath $path -Encoding utf8
    Get-Content -LiteralPath $path
    exit 0
}

if ($Suite -eq 'BrokerLoad') {
    $directory = Join-Path $projectRoot 'target/broker-store-load'
    foreach ($case in @(@{name='normal'; rate=80; limit=120}, @{name='stress'; rate=240; limit=60})) {
        $started = [datetime]::UtcNow
        $exitCode = Invoke-ProjectMaven -MavenArguments @('test-compile', '-Dit.test=BrokerStoreLoadCheck',
            '-Dvf.load.mysqlGroupCommit=true', '-Dvf.load.mysqlWriteHeadroom=true',
            "-Dvf.mix.rate=$($case.rate)", "-Dvf.mix.limit=$($case.limit)", '-Dvf.mix.seconds=4', '-Dvf.mix.order=ABBA',
            'failsafe:integration-test', 'failsafe:verify')
        if ($exitCode -ne 0) { exit $exitCode }
        $null = Assert-ProjectTestReports -Directory (Join-Path $projectRoot 'target/failsafe-reports') `
            -Pattern 'TEST-*BrokerStoreLoadCheck.xml' -NotBeforeUtc $started
        $file = Get-Item -LiteralPath (Join-Path $directory 'result.json')
        $result = Get-Content -LiteralPath $file.FullName -Raw | ConvertFrom-Json
        if ($file.LastWriteTimeUtc -lt $started -or $result.rate -ne $case.rate -or $result.limit -ne $case.limit -or
            ($result.rounds.mode -join '') -cne 'ABBA' -or $false -in $result.rounds.valid) {
            throw 'Missing or invalid mixed-load results.'
        }
        Copy-Item -LiteralPath $file.FullName -Destination (Join-Path $directory "$($case.name).json") -Force
    }
    exit 0
}

if ($Suite -eq 'Recovery') {
    foreach ($module in @('.', 'supplier-simulator')) {
        $exitCode = Invoke-ProjectMaven -MavenArguments @('-f', (Join-Path $module 'pom.xml'), '-DskipTests', 'clean', 'package')
        if ($exitCode -ne 0) { exit $exitCode }
    }
}
if ($Suite -eq 'BusinessDay') {
    & (Join-Path $PSScriptRoot 'checks/test-claim-lookup.ps1')
}
if ($Suite -in 'Login','Reconciliation') {
    $exitCode = Invoke-ProjectMaven -MavenArguments @('-DskipTests', 'package')
    if ($exitCode -ne 0) { exit $exitCode }
}
if ($Suite -ne 'Core') {
    $tests = switch ($Suite) {
        'Messaging' { @('QueuedClaimBrokerCheck') }
        'Recovery' { @('ProcessRecoveryCheck', 'CrossProcessCheck') }
        'Repair' { @('SupplierWorkflowIT#repairOverHttpUsesFreshEvidenceAndReplaysOriginalCommand') }
        'BusinessDay' { @('BusinessDayCheck', 'ClerkShiftIT') }
        'Login' { @('LoginRecoveryCheck', 'RedisProtectionIT', 'IdentityHttpIT') }
        'SqlRecovery' { @('SqlInboxRecoveryCheck') }
        'BrokerRecovery' { @('BrokerClaimAdmissionsIT','BrokerSendContentionIT','BrokerRecoveryCheck','QueuedClaimBrokerCheck','ClaimReceiptRecoveryIT') }
        'StoredUpgrade' { @('MigrationIT','MigrationUpgradeIT','StoredDataUpgradeCheck') }
        'SupplierBacklog' { @('SupplierBacklogCheck') }
        'Reconciliation' { @('ReconciliationBatchReadIT', 'ReconciliationContentionIT', 'ReconciliationIT', 'MigrationIT', 'MigrationUpgradeIT') }
    }
    $started = [datetime]::UtcNow
    $exitCode = Invoke-ProjectMaven -MavenArguments @('test-compile', "-Dit.test=$($tests -join ',')", 'failsafe:integration-test', 'failsafe:verify')
    if ($exitCode -ne 0) { exit $exitCode }
    foreach ($test in $tests) {
        $null = Assert-ProjectTestReports -Directory (Join-Path $projectRoot 'target/failsafe-reports') `
            -Pattern "TEST-*$($test.Split('#')[0]).xml" -NotBeforeUtc $started
    }
    $evidence = @{
        Repair = 'repair-demo'; BusinessDay = 'business-day'; Login = 'login-recovery'
        SqlRecovery = 'sql-inbox-recovery'; BrokerRecovery = 'broker-recovery'
        SupplierBacklog = 'supplier-backlog'; Reconciliation = 'reconciliation-contention'
        StoredUpgrade = 'stored-data-upgrade'
    }
    if ($evidence.ContainsKey($Suite)) {
        $result = Get-Item -LiteralPath (Join-Path $projectRoot "target/$($evidence[$Suite])/result.json")
        if ($result.LastWriteTimeUtc -lt $started) { throw "$Suite evidence is stale." }
        Get-Content -LiteralPath $result.FullName
    }
    if ($Suite -in 'SqlRecovery','Reconciliation','BrokerRecovery') {
        if ($Suite -eq 'BrokerRecovery') {
            $report = & (Join-Path $PSScriptRoot 'checks/test-broker-inventory.ps1')
            $path = Join-Path $projectRoot 'target/broker-inventory.json'
        } elseif ($Suite -eq 'SqlRecovery') {
            $drill = Join-Path $PSScriptRoot 'checks/test-sql-log-recovery.ps1'
            $report = @(
                & $drill -SingleSegment
                & $drill
            )
            $path = Join-Path $projectRoot 'target/sql-inbox-recovery/commands.json'
        } else {
            $report = & (Join-Path $PSScriptRoot 'checks/test-reconciliation-takeover.ps1')
            $path = Join-Path $projectRoot 'target/reconciliation-takeover.json'
        }
        if (!$report -or $report.result -ne 'PASS') { throw "$Suite drill failed." }
        $report | ConvertTo-Json -Depth 6 | Set-Content -LiteralPath $path -Encoding utf8
        Get-Content -LiteralPath $path
    }
    exit 0
}

& (Join-Path $PSScriptRoot 'checks/verify-load-records.ps1')
$total = 0
foreach ($module in @('.', 'supplier-simulator')) {
    $started = [datetime]::UtcNow
    $exitCode = Invoke-ProjectMaven -MavenArguments @('-f', (Join-Path $module 'pom.xml'), 'clean', 'verify')
    if ($exitCode -ne 0) { exit $exitCode }
    foreach ($reports in @('surefire-reports', 'failsafe-reports')) {
        $reportPath = Join-Path $projectRoot "$module/target/$reports"
        $total += Assert-ProjectTestReports -Directory $reportPath -NotBeforeUtc $started
    }
}
Write-Host "Verified $total tests, with no failures or skips."
exit 0
