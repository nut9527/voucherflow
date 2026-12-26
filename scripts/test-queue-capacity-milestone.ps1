$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'queue-capacity-milestone.ps1')

function New-Delivery {
    param([int]$Count, [int]$Second, [int]$Duration)
    @{
        second = $Second
        durationSeconds = $Duration
        planned = $Count
        sent = $Count
        accepted = $Count
        committed = $Count
        visible = $Count
        detailsVerified = $Count
        missingCommit = 0
        missingVisible = 0
        invalidTimeline = 0
        detailsMissing = 0
        detailsMismatched = 0
        eligibleWithinTwoSeconds = [int][Math]::Ceiling($Count * 0.95)
        actualSendToCommit = @{ samples = $Count; p95Ms = 1900 }
        planToCommit = @{ samples = $Count; p95Ms = 1900 }
        actualSendToReceipt = @{ samples = $Count; p95Ms = 200 }
        planToReceipt = @{ samples = $Count; p95Ms = 200 }
        actualSendToVisible = @{ samples = $Count; p95Ms = 1950 }
        planToVisible = @{ samples = $Count; p95Ms = 1950 }
        actualSendToDetail = @{ samples = $Count; p95Ms = 2000 }
        planToDetail = @{ samples = $Count; p95Ms = 2000 }
    }
}

function New-Result {
    param([int]$Duration = 10)
    $expected = 600 * $Duration
    $mixed = if ($Duration -eq 60) { 100 } else { 60 }
    $perSecond = @{}
    for ($second = 0; $second -lt $Duration; $second++) { $perSecond["$second"] = 600 }
    @{
        targetMet = $false
        consistent = $true
        scenario = 'mixed'
        round = 1
        startEpochMs = 1000
        deliveryEvidenceVersion = 2
        resultProtocol = 'poll'
        workerJarSha256 = ('a' * 64)
        environment = @{
            dockerCpuCount = 24
            loadLayout = 'driver-and-store-api-separate'
            rocketMqFlushDiskType = 'SYNC_FLUSH'
            mysqlDurability = @{ innodbFlushLogAtTrxCommit = 1; syncBinlog = 1; binaryLogEnabled = 1; innodbFlushMethod = 'O_DIRECT' }
        }
        feedbackMode = 'enforce'
        warmup = @{ count = 200; rate = 40 }
        claimEngineVersion = 2
        burstRate = 600
        hotWindowDurationSeconds = $Duration
        hotWindowOffsetSeconds = 20
        mixedSeconds = $mixed
        sameHostClock = $false
        commitClock = @{
            valid = $true; source = 'docker-redis-time'; sampleCount = 5; beforeSamples = 2; duringSamples = 1; afterSamples = 2
            lowerClientOffsetMs = -2; upperClientOffsetMs = 2
        }
        databaseClock = @{
            valid = $true; source = 'docker-redis-time'; sampleCount = 5; beforeSamples = 2; duringSamples = 1; afterSamples = 2
            lowerClientOffsetMs = -2; upperClientOffsetMs = 2
        }
        strictHotWindowMet = $true
        sentInHotWindow = $expected
        hotPlannedBySecond = $perSecond
        hotSendsBySecond = $perSecond.Clone()
        hotDispatchP95Ms = 2
        plannedHot = $expected
        sentHot = $expected
        accepted = $expected
        decisions = $expected
        issued = $expected
        committedDecisionSamples = $expected
        rateLimitedHot = 0
        notSentHot = 0
        pendingOrUnknown = 0
        queryMismatch = 0
        missingOrMismatchedHotFacts = 0
        livePolling = @{ outcomes = @{ FULFILLED = $expected; QUEUED = 2 } }
        allDecisionsDrainedWithin5s = $true
        committedDrainMs = 5000
        hotDelivery = New-Delivery $expected 0 $Duration
        hotArrivalCohorts = @(for ($second = 0; $second -lt $Duration; $second += 10) { New-Delivery 6000 $second 10 })
        sustainedThroughputMet = $true
        sustainedInterval = @{ second = 10; durationSeconds = 40; committed = 24000; outstandingAtStart = 7; outstandingAtEnd = 7 }
        hotPoolRefillBatchesDuringWindow = 2
        supplierRequestToVoucherP95Ms = 2000
        supplierVouchersMatched = $true
        missingOrMismatchedBusinessFacts = 0
        redemptions = 10 * $mixed
        hotWindowRedemption = @{ samples = 10 * $Duration; successfulP95Ms = 250 }
        flows = @{
            queued = @{ planned = $expected; valid = $expected; successfulP95Ms = 200 }
            direct = @{ planned = 30 * $mixed; valid = 30 * $mixed; successfulP95Ms = 500 }
            read = @{ planned = 20 * $mixed; valid = 20 * $mixed; successfulP95Ms = 200 }
            redeem = @{ planned = 10 * $mixed; valid = 10 * $mixed; successfulP95Ms = 300 }
            supplier = @{ planned = 2 * $mixed; valid = 2 * $mixed }
        }
    }
}

function Assert-Milestone {
    param($Result, [string]$ExpectedFailure = '', [string]$ResultProtocol = 'poll', [switch]$WarmupResults)
    $issues = @(
        Get-QueueMilestoneFailures -Result $Result -BurstRate 600 -BurstSeconds $Result.hotWindowDurationSeconds `
            -MixedSeconds $Result.mixedSeconds -UnitPool -ResultProtocol $ResultProtocol
        Get-Queue600ProfileFailures -Result $Result -BurstSeconds $Result.hotWindowDurationSeconds -WarmupResults:$WarmupResults
    )
    if ($ExpectedFailure) {
        if (-not ($issues -like "*$ExpectedFailure*")) { throw "应报告 $ExpectedFailure。实际为 $issues" }
    } elseif ($issues.Count -gt 0) {
        throw "应通过验收。实际为 $issues"
    }
}

# 恰好 2 秒本人见券、95% 准时且恰好 5 秒排空的轮次通过。
Assert-Milestone (New-Result | ConvertTo-Json -Depth 8 | ConvertFrom-Json)
Assert-Milestone (New-Result 60)
$regular = New-Result
$regular.warmup.overlap = $false
Assert-Milestone $regular
$regular.warmup.count = 50
Assert-Milestone $regular '常规预热 200 笔'
$regular.scenario = 'soldout'
$regular.targetMet = $true
if (@(Get-QueueMilestoneFailures -Result $regular -BurstRate 200 -BurstSeconds 10).Count) {
    throw '通用验收不应限制常规预热数量'
}
$regular.warmup.overlap = $true
if (-not @(Get-QueueMilestoneFailures -Result $regular -BurstRate 200 -BurstSeconds 10).Count) {
    throw '通用验收应排除重叠预热'
}
$sql = New-Result
$sql.claimDispatch = 'SQL_INBOX'
$sql.inboxAudit = @{rows=6000; pending=0; occupied=0; missingDecision=0}
$sql.environment.rocketMqFlushDiskType = $null
Assert-Milestone $sql
$sql.environment.issueValues = $true
Assert-Milestone $sql '逐单对账'
$sql.localIssueAudit = @{complete=$false}
Assert-Milestone $sql '逐单对账'
$sql.localIssueAudit.complete = $true
Assert-Milestone $sql
$sql.inboxAudit.occupied = 1
Assert-Milestone $sql '待办名额的账目未闭环'
$merged = New-Result
$merged.resultProtocol = 'poll-with-voucher'
Assert-Milestone $merged '' 'poll-with-voucher'
Assert-Milestone $merged '与本轮配置不一致' 'poll'
$merged.resultProtocol = 'wait-with-voucher'
Assert-Milestone $merged '' 'wait-with-voucher'
$merged.warmup.resultsEnabled = $true
$merged.warmup.resultProtocol = 'wait-with-voucher'
$merged.warmup.resultCount = 200
$merged.warmup.resultsVerified = 200
$merged.warmup.resultRequests = 215
$merged.warmup.resultOutcomes = @{ FULFILLED = 200; QUEUED = 15 }
Assert-Milestone $merged '' 'wait-with-voucher' -WarmupResults
Assert-Milestone $merged '结果预热开关与本轮配置不一致' 'wait-with-voucher'
$merged.warmup.resultsVerified = 199
Assert-Milestone $merged '全部预热用户均已核对' 'wait-with-voucher' -WarmupResults
$merged.warmup.resultsVerified = 200
$merged.warmup.resultProtocol = 'wait'
Assert-Milestone $merged '须使用本轮协议' 'wait-with-voucher' -WarmupResults
$jitter = New-Result
$jitter.hotSendsBySecond.'0' = 570
$jitter.hotSendsBySecond.'9' = 630
Assert-Milestone $jitter

$failures = [ordered]@{
    '零预热诊断' = { param($row) $row.warmup.count = 0; '常规预热 200 笔' }
    '重叠预热诊断' = { param($row) $row.warmup.overlap = $true; '常规预热 200 笔' }
    '实际发起 P95' = { param($row) $row.hotDelivery.actualSendToCommit.p95Ms = 2001; 'actualSendToCommit 的 P95' }
    '计划到达 P95' = { param($row) $row.hotDelivery.planToCommit.p95Ms = 2001; 'planToCommit 的 P95' }
    '状态已到但详情迟到' = { param($row) $row.hotDelivery.planToDetail.p95Ms = 2001; 'planToDetail 的 P95' }
    '实际起点取码迟到' = { param($row) $row.hotDelivery.actualSendToDetail.p95Ms = 2001; 'actualSendToDetail 的 P95' }
    '受理迟到' = { param($row) $row.hotDelivery.planToReceipt.p95Ms = 201; '202 P95 超过 200' }
    '结果查询出错后重试成功' = { param($row) $row.livePolling.outcomes.ERROR_503 = 1; '热门结果请求存在错误' }
    '本人错券' = { param($row) $row.hotDelivery.detailsMismatched = 1; 'detailsMismatched=1' }
    '缺少本人详情' = { param($row) $row.hotDelivery.detailsVerified = 5999; 'detailsVerified=5999' }
    '热门未发送' = { param($row) $row.notSentHot = 1; 'notSentHot=1' }
    '热门 429' = { param($row) $row.rateLimitedHot = 1; 'rateLimitedHot=1' }
    '两秒成功人数不足' = { param($row) $row.hotDelivery.eligibleWithinTwoSeconds = 5699; '至少需要 5700' }
    '提交样本不足' = { param($row) $row.hotDelivery.actualSendToCommit.samples = 5999; 'actualSendToCommit 样本或 P95 缺失' }
    '本人未查到终态' = { param($row) $row.hotDelivery.missingVisible = 1; 'missingVisible=1' }
    '超过排空期限' = { param($row) $row.committedDrainMs = 5001; '5 秒内未全部提交' }
    '核销过慢' = { param($row) $row.flows.redeem.successfulP95Ms = 301; 'redeem P95' }
    '热门窗口跨窗漏发' = { param($row) $row.sentInHotWindow = 5999; '热门窗口内实际发送' }
    '整秒停发后补发' = { param($row) $row.hotSendsBySecond.'4' = 0; $row.hotSendsBySecond.'5' = 1200; '第 4 秒' }
    '首秒发压不足' = { param($row) $row.hotSendsBySecond.'0' = 569; $row.hotSendsBySecond.'1' = 616; $row.hotSendsBySecond.'2' = 615; '第 0 秒' }
    '末秒过度补发' = { param($row) $row.hotSendsBySecond.'9' = 631; $row.hotSendsBySecond.'8' = 584; $row.hotSendsBySecond.'7' = 585; '第 9 秒' }
    '未登记逐秒实发' = { param($row) $row.hotSendsBySecond.'4' = 599; '与窗口内总量不符' }
    '逐秒计划量不足' = { param($row) $row.hotPlannedBySecond.'4' = 599; '第 4 秒' }
    '未启用反馈准入' = { param($row) $row.feedbackMode = 'observe'; '须启用反馈准入' }
    '发压进程与门店 API 共用 JVM' = { param($row) $row.environment.loadLayout = 'driver-and-store-api-shared-jvm'; '缺少发压进程独立部署的证据' }
    '发压进程部署证据缺失' = { param($row) $row.environment.loadLayout = $null; '缺少发压进程独立部署的证据' }
    '旧版报告' = { param($row) $row.deliveryEvidenceVersion = $null; $row.targetMet = $true; '缺少新版两秒本人见券证据' }
    '未完成时钟校准' = { param($row) $row.commitClock.valid = $false; '有效误差区间' }
    '时钟区间无效' = { param($row) $row.commitClock.lowerClientOffsetMs = 3; '有效误差区间' }
    '时钟校准缺少期间采样' = { param($row) $row.commitClock.duringSamples = 0; '有效误差区间' }
    '时钟来源不符' = { param($row) $row.commitClock.source = 'client-host'; '有效误差区间' }
    '缺少数据库时钟' = { param($row) $row.databaseClock = $null; '缺少数据库时钟的有效误差区间' }
    '新版跨时钟的最晚提交超出时限' = { param($row) $row.hotDelivery.planToCommit.p95Ms = 2001; 'planToCommit 的 P95' }
    '刷盘配置不一致' = { param($row) $row.environment.mysqlDurability.syncBinlog = 0; '同步刷盘配置' }
}
foreach ($failure in $failures.Values) {
    $row = New-Result
    $expectedFailure = & $failure $row
    Assert-Milestone $row $expectedFailure
}

$sustained = New-Result 60
$sustained.hotArrivalCohorts[0].eligibleWithinTwoSeconds = 5699
Assert-Milestone $sustained '第 0 秒起的 10 秒到达分段'
$sustained = New-Result 60
$sustained.sustainedInterval.committed = 23999
Assert-Milestone $sustained '中段实际提交吞吐不足'
$sustained = New-Result 60
$sustained.sustainedInterval.outstandingAtEnd = 8
Assert-Milestone $sustained '已受理未提交数增加'
$sustained = New-Result 60
$sustained.hotPoolRefillBatchesDuringWindow = 1
Assert-Milestone $sustained '至少两次真实补货'

$series = @(foreach ($duration in @(10, 60)) {
    foreach ($start in 1..3) {
        $row = New-Result $duration
        $row.startEpochMs = $duration * 1000 + $start
        $row
    }
})
function Assert-Series {
    param($Rows, [string]$ExpectedFailure)
    $issues = @(Get-Queue600SeriesFailures -Rows $Rows -Rounds 3 -Durations 10,60)
    if ($ExpectedFailure) {
        if (-not ($issues -like "*$ExpectedFailure*")) { throw "应报告 $ExpectedFailure。实际为 $issues" }
    } elseif ($issues.Count) { throw "双窗口应通过验收。实际为 $issues" }
}
Assert-Series $series
Assert-Series $series[0..2] '60 秒窗口'
$series[5].warmup.count = 0
Assert-Series $series '常规预热 200 笔'
$series[5].warmup.count = 200
foreach ($row in $series) { $row.warmup.overlap = $true }
Assert-Series $series '常规预热 200 笔'
foreach ($row in $series) { $row.warmup.overlap = $false }
Assert-Series $series
$series[5].round = 2
Assert-Series $series '独立启动'
$series[5].round = 1
$series[5].workerJarSha256 = 'b' * 64
Assert-Series $series '同一构建和资源配置'
$series[5].workerJarSha256 = 'a' * 64
$series[5].startEpochMs = $series[4].startEpochMs
Assert-Series $series '独立启动'
$series[5].startEpochMs = 60003
$series[5].warmup.rate = 600
Assert-Series $series '同一预热速率和结果协议'
$series[5].warmup.rate = 40
$series[5].resultProtocol = 'wait'
Assert-Series $series '同一预热速率和结果协议'
$series[5].resultProtocol = 'poll'
$series[5].environment.dockerCpuCount = 12
Assert-Series $series '同一构建和资源配置'
$series[5].environment.dockerCpuCount = 24
foreach ($row in $series) { $row.resultProtocol = 'wait-with-voucher' }
Assert-Series $series
$series[5].warmup.resultsEnabled = $true
Assert-Series $series '相同的结果预热配置'
$series[5].warmup.resultsEnabled = $false
foreach ($row in $series) {
    $row.claimDispatch = 'SQL_INBOX'
    $row.inboxAdmissionBatchSize = 16
    $row.inboxAdmissionBatchWindowMs = 5
}
Assert-Series $series
$series[2].inboxAdmissionBatchWindowMs = 3
Assert-Series $series 'SQL 受理批量和收集窗口'
$series[2].inboxAdmissionBatchWindowMs = 5
$series[3].inboxAdmissionBatchSize = 8
Assert-Series $series 'SQL 受理批量和收集窗口'
$series[3].inboxAdmissionBatchSize = 16
foreach ($row in $series) { $row.inboxAdmissionBatchSize = 17 }
Assert-Series $series 'SQL 受理批量和收集窗口'
foreach ($row in $series) {
    $row.environment.integratedClaimFlow = $true
    $row.environment.flowPeersVerified = $true
    $row.environment.resultVoucherBatchSize = 32
    $row.environment.directPermitScope = 'transaction'
    $row.workerBatchSize = 32
}
foreach ($size in 16,17,32) {
    foreach ($row in $series) { $row.inboxAdmissionBatchSize = $size }
    Assert-Series $series
}
$series[2].workerBatchSize = 24
Assert-Series $series '联合候选'
$series[2].workerBatchSize = 32
$series[2].environment.integratedClaimFlow = $false
Assert-Series $series '联合候选'
$series[2].environment.integratedClaimFlow = $true
foreach ($row in $series) { $row.inboxAdmissionBatchSize = 33 }
Assert-Series $series 'SQL 受理批量和收集窗口'
foreach ($row in $series) { $row.inboxAdmissionBatchSize = 16 }
foreach ($row in $series) { $row.inboxAdmissionBatchWindowMs = 0 }
Assert-Series $series
foreach ($row in $series) { $row.Remove('inboxAdmissionBatchWindowMs') }
Assert-Series $series 'SQL 受理批量和收集窗口'

Write-Output '两秒本人见券验收断言通过'
