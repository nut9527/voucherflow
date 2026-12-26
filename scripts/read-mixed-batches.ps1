# 只读核对一次持续混合窗口。主库与逐笔证据求交，不覆盖原始报告或验收结果。
param([Parameter(Mandatory)][string]$Report)
$ErrorActionPreference = 'Stop'
$file = Get-Item -LiteralPath $Report
$reports = @(Get-Content -LiteralPath $file.FullName -Encoding UTF8 -Raw | ConvertFrom-Json)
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
