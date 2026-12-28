# 从单轮原始报告和同目录日志读取诊断数据，不改写报告或正式验收结论。
param(
    [Parameter(Mandatory)][ValidateSet('Stages','Storage','Batches')][string]$View,
    [Parameter(Mandatory)][string]$Report
)
$ErrorActionPreference = 'Stop'

# 每个已提交的发券批次记一个样本，按事务开始时刻分秒。
function Read-IssueStages($file, $reports) {
    $r = $reports[0]
    if ($reports.Count -ne 1 -or $r.scenario -ne 'mixed' -or $r.environment.peerPlacement -ne 'isolated-docker-bridge' -or
            $r.environment.storeApiPlacement -ne 'isolated-docker-bridge') {
        throw '需要单轮混合报告，Worker 和门店均在 Docker 内'
    }
    $clock = $r.commitClock
    $offset = if ($clock.valid) { ($clock.lowerClientOffsetMs + $clock.upperClientOffsetMs) / 2.0 } else { 0 }
    $origin = $r.hotWindowStartMs - $offset
    $stages = 'stockAcquire','orders','stockBind','decisions','ledger','vouchers','notifications','slotReturn','commit','total'
    $storeLog = Join-Path $file.DirectoryName 'queued-store-api.log'
    $workerLogs = Get-ChildItem -LiteralPath $file.DirectoryName -File -Filter 'queued-worker*.log' |
        Where-Object Name -Match '^queued-worker(-\d+)?\.log$'

    function Read-IssueBatches($paths, [switch]$Worker) {
        $pattern = '\bVF_ISSUE_US(?: +(\d+)){13}\b'
        foreach ($line in (Select-String -LiteralPath $paths -Pattern $pattern)) {
            $fields = $line.Matches[0].Groups[1].Captures
            if ($Worker -and [long]$fields[1].Value -ne $r.hotCampaignId) { continue }
            $ms = [long]$fields[0].Value - $origin
            $batch = [ordered]@{startMs=$ms; second=[int][math]::Floor($ms/1000); rows=[int]$fields[2].Value}
            for ($i = 0; $i -lt $stages.Length; $i++) {
                $batch[$stages[$i]+'Us'] = [long]$fields[$i+3].Value
            }
            [pscustomobject]$batch
        }
    }

    function Get-IssuePercentiles([long[]]$values) {
        $n = $values.Length
        if (!$n) { return $null }
        [array]::Sort($values)
        [pscustomobject]@{p50=$values[[math]::Ceiling($n*.50)-1]; p95=$values[[math]::Ceiling($n*.95)-1]
            p99=$values[[math]::Ceiling($n*.99)-1]; max=$values[-1]}
    }

    function Measure-IssueBatches($batches) {
        $stats = [ordered]@{}
        foreach ($stage in $stages) {
            $stats[$stage] = Get-IssuePercentiles $batches.($stage+'Us')
        }
        [pscustomobject]@{batches=$batches.Count; rows=[int]($batches | Measure-Object rows -Sum).Sum; stagesUs=$stats}
    }

    function Get-IssueSummary($batches) {
        [pscustomobject]@{
            all=Measure-IssueBatches $batches
            opening=Measure-IssueBatches @($batches | Where-Object { $_.second -ge 0 -and $_.second -lt 10 })
            slowest=@($batches | Sort-Object totalUs -Descending -Top 12)
        }
    }

    $hot = @(Read-IssueBatches $workerLogs.FullName -Worker)
    $store = @(Read-IssueBatches $storeLog)
    $pattern = '\bVF_DIRECT_CLAIM (\d+) (direct|supplier) (ok|error|rejected) (\d+) (\d+) '
    $permits = @(foreach ($line in (Select-String -LiteralPath $storeLog -Pattern $pattern)) {
        $g = $line.Matches[0].Groups
        $ms = [long]$g[1].Value - $origin
        [pscustomobject]@{startMs=$ms; second=[int][math]::Floor($ms/1000); kind=$g[2].Value; outcome=$g[3].Value
            waitUs=[long]$g[4].Value/1000; heldUs=[long]$g[5].Value/1000}
    })
    $byWorker = ($hot | Group-Object second -AsHashTable) ?? @{}
    $byStore = ($store | Group-Object second -AsHashTable) ?? @{}
    $byPermit = ($permits | Group-Object second -AsHashTable) ?? @{}
    $timeline = @{}
    foreach ($tick in $r.workerTimeline) { $timeline[[int]($tick.secondFromRoundStart - $r.hotWindowOffsetSeconds)] = $tick }

    # Cohorts use planned arrival. Batches and permits use their start. Keep the original commit log buckets separate.
    $seconds = foreach ($cohort in $r.inboxBySecond) {
        $s = [int]$cohort.second
        $worker = Measure-IssueBatches $byWorker[$s]
        $direct = Measure-IssueBatches $byStore[$s]
        $calls = $byPermit[$s]
        $held = Get-IssuePercentiles ($calls | Where-Object heldUs -gt 0).heldUs
        [pscustomobject]@{
            second=$s; planned429=$cohort.http429; timely=$cohort.eligibleWithinTwoSeconds
            receipts=$timeline[$s].queuedAcceptedReceipts; workerLogCommits=$timeline[$s].newDecisionsCommitted
            workerBatches=$worker.batches; workerRows=$worker.rows; storeRows=$direct.rows
            stockAcquireP95Us=$worker.stagesUs.stockAcquire.p95; ordersP95Us=$worker.stagesUs.orders.p95
            stockBindP95Us=$worker.stagesUs.stockBind.p95; decisionsP95Us=$worker.stagesUs.decisions.p95
            workerP95Us=$worker.stagesUs.total.p95; commitP95Us=$worker.stagesUs.commit.p95
            ledgerP95Us=$worker.stagesUs.ledger.p95; vouchersP95Us=$worker.stagesUs.vouchers.p95
            notificationsP95Us=$worker.stagesUs.notifications.p95; slotReturnP95Us=$worker.stagesUs.slotReturn.p95
            storeLedgerP95Us=$direct.stagesUs.ledger.p95; storeVouchersP95Us=$direct.stagesUs.vouchers.p95
            storeNotificationsP95Us=$direct.stagesUs.notifications.p95; storeCommitP95Us=$direct.stagesUs.commit.p95
            storeP95Us=$direct.stagesUs.total.p95; heldP95Us=$held.p95; heldMaxUs=$held.max
            directRejected=if ($permits.Count) { @($calls | Where-Object { $_.kind -eq 'direct' -and $_.outcome -eq 'rejected' }).Count }
            supplierRejected=if ($permits.Count) { @($calls | Where-Object { $_.kind -eq 'supplier' -and $_.outcome -eq 'rejected' }).Count }
        }
    }
    $summary = Get-IssueSummary $hot
    $directSummary = Get-IssueSummary $store
    [pscustomobject]@{
        workerJarSha256=$r.workerJarSha256; clockValid=$clock.valid
        issueValues=$r.environment.issueValues; issueStages=$r.environment.issueStages
        bucketBasis=if ($clock.valid) {'diagnostic-midpoint'} else {'uncalibrated-raw'}
        offsetMs=$offset; issued=$r.issued; workerRowsMatch=($summary.all.rows -eq $r.issued)
        directSuccess=$r.flows.direct.valid; storeRowsMatch=($directSummary.all.rows -eq $r.flows.direct.valid)
        worker=$summary; store=$directSummary
        permits=[pscustomobject]@{calls=$permits.Count
            rejected=if ($permits.Count) { @($permits | Where-Object outcome -eq 'rejected').Count }
            longest=@($permits | Sort-Object heldUs -Descending -Top 10)}
        seconds=@($seconds)
    }
}

# 单轮 600/s 压测。数据库采样使用原始时钟，单独保留计划到达分组。
function Read-QueueStorage($file, $reports) {
    . (Join-Path $PSScriptRoot 'queue-capacity-milestone.ps1')
    $r = $reports[0]
    if ($reports.Count -ne 1 -or $r.round -ne 1 -or $r.scenario -ne 'mixed' -or
            $r.burstRate -ne 600 -or $r.claimDispatch -ne 'SQL_INBOX' -or
            $r.environment.storeApiPlacement -ne 'isolated-docker-bridge') {
        throw '需要独立启动的单轮 600/s SQL 混合报告，门店须在 Docker 内'
    }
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
}

# 复核持续窗口中段，取主库快照与逐笔提交证据的交集。
function Read-MixedBatches($file, $reports) {
    $r = $reports[0]
    $db = $r.mixedCommitSnapshots
    if ($reports.Count -ne 1 -or $r.scenario -ne 'mixed' -or $r.round -ne 1 -or
            $r.hotWindowDurationSeconds -ne 60 -or $r.sustainedInterval.second -ne 10 -or
            $r.sustainedInterval.durationSeconds -ne 40 -or !$r.commitBoundaries.gateMatches -or
            $db.verdict -notin @('CONFIRMED','SHORTFALL','INCONCLUSIVE') -or
            !$r.consistent -or $r.issued -ne $r.plannedHot -or $r.accepted -ne $r.plannedHot) {
        throw '需要校时有效、快照有界、全量已受理并核账通过的单轮 60 秒混合报告'
    }
    $users = @{}
    $rows = @{}
    $lineNo = 0
    foreach ($line in [IO.File]::ReadLines("$($file.FullName)-mixed-1.jsonl")) {
        $lineNo++
        $doc = [System.Text.Json.JsonDocument]::Parse($line)
        try {
            $a = $doc.RootElement
            $v = [pscustomobject]@{
                row = $lineNo
                claim = $a.GetProperty('claimId').GetString()
                receipt = $a.GetProperty('receiptAtMs').GetInt64()
                lower = $a.GetProperty('earliestCommittedAtMs').GetInt64()
                upper = $a.GetProperty('committedAtMs').GetInt64()
                worker = $a.GetProperty('workerCommitAtMs').GetInt64()
                detail = $a.GetProperty('firstDetailAtMs').GetInt64()
                tx = $null
            }
            $users.Add($a.GetProperty('userId').GetInt64(), $v)
        } finally { $doc.Dispose() }
    }
    if ($lineNo -ne $r.issued) { throw '逐笔时间线不完整' }

    # TX_ID 只在单个 Worker 进程内唯一。同一事务每个用户各有一条提交记录。
    $marker = [regex]("VF_TX_US (\d+) (\d+) (\d+) (\d+) \d+ \d+ TX_ID (\d+) VF_COMMIT_US (\d+) (\d+)" +
            "(?: VF_INBOX_US (\d+) (\d+) (\d+))?.*VF_CLAIM_COMMITTED $($r.hotCampaignId) (\d+) (\d+)$")
    foreach ($log in Get-ChildItem -LiteralPath $file.DirectoryName -Filter 'queued-worker-*.log') {
        foreach ($line in [IO.File]::ReadLines($log.FullName)) {
            $m = $marker.Match($line)
            if (!$m.Success) { continue }
            $g = $m.Groups
            $id = $log.BaseName.Replace('queued-worker-','W') + '/T' + $g[5].Value
            $v = $users[[long]$g[11].Value]
            if (!$v -or $v.tx -or $v.worker -ne [long]$g[12].Value -or
                    $v.upper -ne $v.worker + $r.commitClock.upperClientOffsetMs + 1) { throw "Worker 提交记录不匹配 $id" }
            $v.tx = $id
            if (!$rows.ContainsKey($id)) { $rows[$id] = @{ n=0; fields=$g } }
            $rows[$id].n++
        }
    }
    if ($users.Values.Where({ !$_.tx }).Count) { throw '缺少 Worker 事务记录' }

    $origins = @{}
    foreach ($o in $r.boundaryStockSources) { $origins.Add([int]$o.timelineRow, $o) }
    $admissions = @{}
    if ($r.environment.ingressOutput -eq 'BATCH') {
        $log = Join-Path $file.DirectoryName 'queued-hot-api.log'
        $batchNo = 0
        foreach ($line in [IO.File]::ReadLines($log)) {
            $index = $line.IndexOf("VF_INBOX_BATCH $($r.hotCampaignId) ")
            if ($index -lt 0) { continue }
            $b = $line.Substring($index).Split(' ')
            if ($b[4] -ne 'ok') { continue }
            $batchNo++
            if ($b[18] -ne 'trace' -or $b[27] -ne 'take') { throw '入口批次日志格式不匹配' }
            # 批次起点为整毫秒，JDBC commit 返回时间按相对纳秒估算。
            $returned = if ([long]$b[14] -ge 0 -and [long]$b[23] -ge 0) {
                [long]$b[2] * 1000 + [long][math]::Floor(([long]$b[23] + [long]$b[14]) / 1000)
            }
            foreach ($claim in $b[26].Split(',')) {
                $admissions.Add($claim, @{ batch=$batchNo; commitUs=$returned })
            }
        }
    }

    function Measure-CommitEdge($snapshot) {
        $ms = $r.hotWindowStartMs + 1000L * $snapshot.second
        if ($snapshot.clientEpochUs -ne $ms * 1000L) { throw '客户端时间原点不一致' }
        $received = $users.Values.Where({ $_.receipt -lt $ms })
        $possible = $received.Where({ $_.upper -ge $ms })
        $certain = $received.Where({ $_.lower -ge $ms })
        if ($received.Count -ne $snapshot.received) { throw '回执数与主库快照的时间基准不一致' }
        $low = [math]::Max([long]$certain.Count, [long]$snapshot.outstandingMin)
        $high = [math]::Min([long]$possible.Count, [long]$snapshot.outstandingMax)
        # 尚未收到 202 也可能已发券。只在排除这些行后，才能用回执减积压精确计数。
        $early = $users.Values.Where({ $_.receipt -ge $ms -and $_.upper -lt $ms }).Count
        $maybe = $users.Values.Where({ $_.receipt -ge $ms -and $_.lower -lt $ms }).Count
        $doneMin = [math]::Max([long]$snapshot.doneMin, $received.Count - $high + $early)
        $doneMax = [math]::Min([long]$snapshot.doneMax, $received.Count - $low + $maybe)
        if ($low -gt $high -or $doneMin -gt $doneMax) { throw '主库和提交边界互相矛盾' }

        $batches = foreach ($group in $possible | Group-Object tx | Sort-Object Name) {
            $tx = $rows[$group.Name]
            $g = $tx.fields
            $source = @($group.Group | ForEach-Object { $origins[$_.row] } | Where-Object { $_ })
            $entries = @($group.Group | ForEach-Object { $admissions[$_.claim] } | Where-Object { $_ })
            $edge = $ms * 1000L
            if ($r.environment.issueStages -and $r.environment.integratedClaimFlow -and
                    (!$g[8].Success -or $source.Count -ne $group.Count)) { throw "取件或库存来源缺失 $($group.Name)" }
            if ($r.environment.ingressOutput -eq 'BATCH' -and $entries.Count -ne $group.Count) {
                throw "受理记录缺失 $($group.Name)"
            }
            [pscustomobject]@{
                transaction = $group.Name
                size = $tx.n
                possible = $group.Count
                certain = if ($low -eq $possible.Count) { $group.Count } else { $group.Group.Where({ $_.lower -ge $ms }).Count }
                receiptsMs = @($group.Group | ForEach-Object { $_.receipt - $ms } | Sort-Object)
                commitStartUs = [long]$g[6].Value - $edge
                commitEndUs = [long]$g[7].Value - $edge
                bodyUs = [long]$g[2].Value
                commitUs = [long]$g[3].Value
                takeUs = if ($g[8].Success) { [long]$g[8].Value - $edge }
                releaseStatementEndUs = if ($g[9].Success) { [long]$g[9].Value - $edge }
                releaseStatementUs = if ($g[10].Success) { [long]$g[10].Value }
                admission = if ($entries.Count) {
                    ,@($entries | Group-Object batch | ForEach-Object {
                        $finish = $_.Group[0].commitUs
                        [pscustomobject]@{batch=[int]$_.Name; rows=$_.Count; returnedUs=if ($finish) { $finish - $edge }}
                    })
                }
                stock = if ($source.Count) {
                    ,@($source | Group-Object bucket,firstUnit | ForEach-Object {
                        $s = $_.Group[0]
                        [pscustomobject]@{bucket=$s.bucket; firstUnit=$s.firstUnit; rows=$_.Count; createdMs=$s.createdMs - $ms}
                    })
                }
                lastDetailMs = [long]($group.Group.detail | Measure-Object -Maximum).Maximum - $ms
            }
        }
        [pscustomobject]@{
            second=$snapshot.second; receipts=$received.Count
            unreceiptedDoneMin=$early; unreceiptedDoneMax=$maybe
            workerPendingMin=$certain.Count; workerPendingMax=$possible.Count
            pendingMin=$low; pendingMax=$high; doneMin=$doneMin; doneMax=$doneMax
            possibleBatches=@($batches)
        }
    }

    $first = Measure-CommitEdge $db.start
    $last = Measure-CommitEdge $db.end
    [pscustomobject]@{
        scriptCommitted=$r.sustainedInterval.committed; scriptPassed=$r.sustainedThroughputMet
        jointCommittedMin=$last.doneMin - $first.doneMax; jointCommittedMax=$last.doneMax - $first.doneMin
        workerClockMs=@($r.commitClock.lowerClientOffsetMs, $r.commitClock.upperClientOffsetMs)
        start=$first; end=$last
    }
}

$file = Get-Item -LiteralPath $Report
$reports = @(Get-Content -LiteralPath $file.FullName -Raw -Encoding UTF8 | ConvertFrom-Json)
switch ($View) {
    'Stages'  { Read-IssueStages $file $reports }
    'Storage' { Read-QueueStorage $file $reports }
    'Batches' { Read-MixedBatches $file $reports }
}
