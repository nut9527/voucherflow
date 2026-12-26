# Summarize one independent 600/s run. Keep wall clock observations separate from admission cohorts.
param([Parameter(Mandatory)][string]$Report)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'queue-capacity-milestone.ps1')
$file = Get-Item -LiteralPath $Report
$rows = @(Get-Content -LiteralPath $file.FullName -Raw -Encoding UTF8 | ConvertFrom-Json)
if ($rows.Count -ne 1 -or $rows[0].round -ne 1 -or $rows[0].scenario -ne 'mixed' -or
        $rows[0].burstRate -ne 600 -or $rows[0].claimDispatch -ne 'SQL_INBOX' -or
        $rows[0].environment.storeApiPlacement -ne 'isolated-docker-bridge') {
    throw '需要独立启动的单轮 600/s SQL 混合报告，门店须在 Docker 内'
}
$r = $rows[0]
$window = $r.hotWindowDurationSeconds
$issues = @(Get-QueueMilestoneFailures $r 600 $window $r.mixedSeconds -UnitPool -ResultProtocol 'wait-with-voucher'
            Get-Queue600ProfileFailures $r $window -WarmupResults)
$origin = $r.hotWindowStartMs
$ticks = @($r.apiDiagnostics.mysqlSampleTimeline | Where-Object { $_.mode -eq 'FULL' })
$previous = @{}
$sync = foreach ($tick in $ticks) {
    foreach ($io in $tick.logFileIo) {
        $prior = $previous[$io.eventName]
        $previous[$io.eventName] = $io
        if (!$prior) { continue }
        # MISC includes more than fsync. These are cumulative server counters, not one operation's latency.
        $delta = [math]::Round($io.miscWaitMs - $prior.miscWaitMs, 3)
        if ($delta -ge 500) {
            [pscustomobject]@{event=$io.eventName; fromMs=$prior.databaseEpochMs-$origin
                toMs=$io.databaseEpochMs-$origin; miscDeltaMs=$delta}
        }
    }
}
$waits = foreach ($tick in $ticks) {
    foreach ($session in $tick.sessions) {
        if ($session.waitEvent -notin 'wait/io/file/sql/binlog','wait/io/file/innodb/innodb_log_file' -or
                $session.waitOperation -ne 'sync') { continue }
        [pscustomobject]@{databaseMs=[math]::Round($session.databaseEpochUs/1000 - $origin, 3)
            event=$session.waitEvent; statementMs=[math]::Round($session.statementElapsedUs/1000, 2)
            committing=@($tick.sessions | Where-Object state -eq COMMIT | Select-Object -ExpandProperty connectionId -Unique).Count
            lockRows=$tick.lockRows}
    }
}
# Nested handler waits can repeat a connection ID. Count distinct sessions, not joined rows.
$slow = foreach ($tick in $ticks) {
    $active = @($tick.sessions | Where-Object { $_.statementElapsedUs -ge 100000 })
    if (!$active.Count) { continue }
    [pscustomobject]@{databaseMs=[math]::Round($active[0].databaseEpochUs/1000 - $origin, 3)
        slowConnections=@($active | Select-Object -ExpandProperty connectionId -Unique).Count
        insertSelect=@($active | Where-Object statementEvent -eq 'statement/sql/insert_select' | Select-Object -ExpandProperty connectionId -Unique).Count
        commit=@($active | Where-Object state -eq COMMIT | Select-Object -ExpandProperty connectionId -Unique).Count
        maxStatementMs=[math]::Round(($active | Measure-Object statementElapsedUs -Maximum).Maximum/1000, 2)
        lockRows=$tick.lockRows}
}
$storeLog = Join-Path $file.DirectoryName 'queued-store-api.log'
$pattern = 'VF_DIRECT_CLAIM (\d+) (direct|supplier) (ok|error|rejected) (\d+) (\d+) '
$store = @(foreach ($match in (Select-String -LiteralPath $storeLog -Pattern $pattern)) {
    $g = $match.Matches[0].Groups
    $at = [long]$g[1].Value - $origin
    [pscustomobject]@{kind=$g[2].Value; outcome=$g[3].Value; heldMs=[math]::Round([long]$g[5].Value/1e6,3)
        rawMs=$at
        earliestSecond=if ($r.commitClock.valid) {[math]::Floor(($at+$r.commitClock.lowerClientOffsetMs)/1000)}
        latestSecond=if ($r.commitClock.valid) {[math]::Floor(($at+$r.commitClock.upperClientOffsetMs+1)/1000)}}
})
$hot = foreach ($tick in $r.workerTimeline) {
    $second = $tick.secondFromRoundStart - $r.hotWindowOffsetSeconds
    if ($second -lt 0 -or $second -ge $window) { continue }
    $cohort = $r.inboxBySecond[$second]
    if ($null -eq $cohort -or $cohort.second -ne $second) { throw "缺少第 $second 秒到达数据" }
    [pscustomobject]@{second=$second; planned429=$cohort.http429; receipts=$tick.queuedAcceptedReceipts
        workerLogCommits=$tick.newDecisionsCommitted; workerCommitP95Us=$tick.workerBeforeToAfterCommitP95Us
        timely=$cohort.eligibleWithinTwoSeconds}
}
$rejections = @($store | Where-Object outcome -eq 'rejected')
$longestProbe = $ticks | Sort-Object durationMs -Descending | Select-Object -First 1
[pscustomobject]@{
    reportSha256=(Get-FileHash -LiteralPath $file.FullName -Algorithm SHA256).Hash.ToLowerInvariant()
    workerJarSha256=$r.workerJarSha256; storage=$r.environment.mysqlStorage
    durability=$r.environment.mysqlDurability; capacity=$r.environment.mysqlCapacity; logSettings=$r.environment.mysqlLogSettings
    planned=$r.plannedHot; accepted=$r.accepted; issued=$r.issued; verified=$r.hotDelivery.detailsVerified
    timely=$r.hotDelivery.eligibleWithinTwoSeconds; cohorts=@($r.hotArrivalCohorts | ForEach-Object eligibleWithinTwoSeconds)
    receiptP95Ms=$r.hotDelivery.planToReceipt.p95Ms; detailP95Ms=$r.hotDelivery.planToDetail.p95Ms
    redemptionP95Ms=$r.flows.redeem.successfulP95Ms; storeRejections=$r.storeClaimRejections
    hotRejections=$r.inboxAdmissionMetrics.rejectedByReason; middle=$r.sustainedInterval
    clock=$r.commitClock; databaseClock=$r.databaseClock; consistent=$r.consistent; inbox=$r.inboxAudit
    missingAccepted=$r.missingAccepted; decidedWithoutReceipt=$r.decidedWithoutReceipt
    fullSamples=$ticks.Count; sessionSampleFailures=$r.apiDiagnostics.sessionSampleFailures
    slowestProbe=if ($longestProbe) {
        [pscustomobject]@{driverMs=$longestProbe.driverStartEpochMs-$origin; durationMs=$longestProbe.durationMs
            locksMs=$longestProbe.lockQueryMs; statusMs=$longestProbe.resourceQueryMs
            logQueryMs=$longestProbe.fileIoQueryMs; sessionsMs=$longestProbe.sessionQueryMs}
    }
    fileIoSampleFailures=$r.apiDiagnostics.fileIoSampleFailures; lockSampleFailures=$r.apiDiagnostics.lockSampleFailures
    lockEdges=@(foreach ($edge in $r.apiDiagnostics.lockSamples) {
        [pscustomobject]@{driverMs=$edge.sampleEpochMs-$origin;table=$edge.tableName;index=$edge.indexName
            blockerTable=$edge.blockingTableName;blockerIndex=$edge.blockingIndexName;waitingAgeMs=$edge.waitingAgeMs}
    })
    syncObservations=@($waits); largeMiscDeltas=@($sync); slowStatementSamples=@($slow); seconds=@($hot)
    storeLogEntries=$store.Count; storeLogRejections=$rejections.Count
    storeRejectIntervals=@($rejections | Group-Object kind,earliestSecond,latestSecond | ForEach-Object {
        [pscustomobject]@{kind=$_.Group[0].kind; from=$_.Group[0].earliestSecond; to=$_.Group[0].latestSecond; count=$_.Count}
    })
    longestPermitHolds=@($store | Sort-Object heldMs -Descending | Select-Object -First 10)
    passed=($issues.Count -eq 0); issues=@($issues | Select-Object -Unique)
}
