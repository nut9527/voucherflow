# One sample per committed issue batch. These diagnostic time buckets never feed the milestone.
param([Parameter(Mandatory)][string]$Report)
$ErrorActionPreference = 'Stop'
$file = Get-Item -LiteralPath $Report
$reports = @(Get-Content -LiteralPath $file.FullName -Raw -Encoding UTF8 | ConvertFrom-Json)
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
