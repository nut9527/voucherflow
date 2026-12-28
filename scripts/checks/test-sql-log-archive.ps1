#Requires -Version 7.2
# 停机后按两个明确的归档位点分别还原；可选钩子另测最后一个位点的异地移交。
param([scriptblock]$OnSealed, [scriptblock]$OnCheckpoint)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot '../lib/project-runtime.ps1')
# 避免与归档命令作用域中的同名回调相互遮蔽。
$checkpointHook = $OnCheckpoint

$capture = {
    param($TestRun,$FixtureId,$Tool)
    $poll = @{ Action='AutoArchive'; Run=$TestRun; Project=$TestRun; IntervalSeconds=1 }
    $deliveries = [Collections.Generic.List[string]]::new()
    # 首次移交失败时，本地已经封存。进程重新启动，原位点仍可核验和重传。
    try {
        $null = & $Tool @poll -Cycles 1 -OnCheckpoint {
            param($RunId,$Id)
            $deliveries.Add($Id)
            throw 'Injected delivery failure.'
        }
        throw 'The failed delivery went unnoticed.'
    } catch {
        if ($_.Exception.Message -notlike '*delivery failed*') { throw }
    }
    $earliest = & $Tool -Action Verify -Run $TestRun -Checkpoint $deliveries[0]
    if ($earliest.state -cne 'VERIFIED' -or $earliest.segments -ne 1) { throw 'First checkpoint missing.' }
    $policy = Join-Path $PSScriptRoot '../recovery/backup-policy.ps1'
    $failed = & $policy -Runs @($TestRun)
    if ('DELIVERY_FAILED' -notin $failed.alerts -or 'NO_OFFSITE' -notin $failed.alerts -or !$failed.retentionBlocked) {
        throw 'Failed handoff went unreported.'
    }
    # 模拟上轮在原子发布前中断，未发布的目录不可成为恢复点。
    $logRoot = Join-Path (Get-VfProjectRoot) ".local/recovery/$TestRun/sql-log"
    $null = New-Item -ItemType Directory -Path (Join-Path $logRoot ('.pending-' + [guid]::NewGuid().ToString('N')))
    $cycles = @(& $Tool @poll -Cycles 3 -OnCheckpoint {
        param($RunId,$Id)
        $deliveries.Add($Id)
        if ($checkpointHook) { & $checkpointHook $RunId $Id | Out-Null }
        if ($deliveries.Count -eq 2) {
            try {
                $null = & $Tool @poll -Cycles 1
                throw 'Concurrent archive writer was not rejected.'
            } catch {
                if ($_.Exception.Message -notlike '*Cannot acquire archive lock*') { throw }
            }
            Invoke-VfTestQuery $FixtureId 'INSERT INTO receipts VALUES(3)'
        } elseif ($deliveries.Count -eq 3) {
            Invoke-VfTestQuery $FixtureId 'FLUSH BINARY LOGS; INSERT INTO receipts VALUES(4)'
        }
        'DELIVERED'
    })
    $pointsDir = Join-Path $logRoot 'checkpoints'
    if ($deliveries.Count -ne 4 -or $deliveries[0] -cne $deliveries[1] -or
        ($cycles.offsite -join ',') -cne 'DELIVERED,DELIVERED,DELIVERED' -or
        ($cycles.state -join ',') -cne 'UNCHANGED,ARCHIVED,ARCHIVED' -or
        ($cycles.segments -join ',') -cne '1,1,2' -or $cycles[1].offset -le $earliest.offset -or
        @(Get-ChildItem -LiteralPath $pointsDir -Force).Count -ne 3) {
        throw 'Restart, idempotency, single-file growth or rotation failed.'
    }
    $health = & $policy -Runs @($TestRun)
    $stale = & $policy -Runs @($TestRun) -NowUtc ([datetimeoffset]::UtcNow.AddMinutes(5))
    if (!$stale.retentionBlocked -or 'STALE_HEARTBEAT' -notin $stale.alerts) { throw 'Missing stale heartbeat alarm.' }
    $timing = $null
    if ($health.latestOffsite) {
        if ($health.state -ne 'HEALTHY' -or $health.latestOffsite.checkpoint -ne $cycles[-1].checkpoint -or
            $health.kept.Count -ne 3 -or $health.candidates.Count) { throw 'Unexpected recovery-point policy.' }
        $proof = $health.latestOffsite
        $timing = [pscustomobject]@{
            observedAt=$proof.observedAt; verifiedAt=$proof.verifiedAt
            captureMs=[math]::Ceiling(($proof.archivedAt-$proof.observedAt).TotalMilliseconds)
            verifiedLagMs=[math]::Ceiling(($proof.verifiedAt-$proof.observedAt).TotalMilliseconds)
            heartbeatAgeSeconds=$health.heartbeatAgeSeconds; retained=$health.kept.Count
            deliveryFailureAlerts=$failed.alerts; simulatedStaleAlerts=$stale.alerts
        }
    }
    # 截止点后新增一行。篡改本轮测试末段清单，必须拒绝在损坏的前序位点上继续推进。
    Invoke-VfTestQuery $FixtureId 'INSERT INTO receipts VALUES(5)'
    $latest = $cycles[-1]
    $sums = Join-Path $pointsDir "$($latest.checkpoint)/archive/checksums.sha256"
    $original = [IO.File]::ReadAllBytes($sums)
    try {
        [IO.File]::WriteAllText($sums, 'broken')
        try {
            $null = & $Tool @poll -Cycles 1
            throw 'Damaged predecessor accepted.'
        } catch {
            if ($_.Exception.Message -notlike '*Archive inventory mismatch*') { throw }
        }
        $null = & $Tool -Action Verify -Run $TestRun -Checkpoint $earliest.checkpoint
    } finally { [IO.File]::WriteAllBytes($sums,$original) }
    $verified = & $Tool -Action Verify -Run $TestRun -Checkpoint $latest.checkpoint
    if ($verified.state -cne 'VERIFIED' -or @(Get-ChildItem -LiteralPath $pointsDir -Force).Count -ne 3) {
        throw 'A failed archive modified the available recovery points.'
    }
    [pscustomobject]@{ first=$earliest; last=$latest; cycles=$cycles.state; timing=$timing }
}

$offline = {
    param($TestRun,$Captures)
    $firstValues = Test-VfRestoreReceipts $Captures.first '1,2' 1
    $lastValues = Test-VfRestoreReceipts $Captures.last '1,2,3,4' 2
    $offsite = if ($OnSealed) { & $OnSealed $TestRun $Captures.last.checkpoint }
    [pscustomobject]@{
        result='PASS'; sourceOffline=$true; checkpoints=3; restartCycles=$Captures.cycles
        firstCheckpoint=$Captures.first.checkpoint; firstReceipts=$firstValues
        lastCheckpoint=$Captures.last.checkpoint; lastReceipts=$lastValues; excludedAfterCutoff=5
        deliveryRetried=$true; concurrentWriterRejected=$true; damagedPredecessorRejected=$true
        offsite=$offsite; timing=$Captures.timing
    }
}

& (Join-Path $PSScriptRoot 'test-sql-log-recovery.ps1') -ArchiveSteps $capture -OfflineSteps $offline
