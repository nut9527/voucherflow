function Get-QueueDeliveryFailures {
    param($Delivery, [int]$Expected)

    foreach ($field in @('planned', 'sent', 'accepted', 'committed', 'visible', 'detailsVerified')) {
        if ($Delivery.$field -ne $Expected) { "$field=$($Delivery.$field)，应为 $Expected" }
    }
    foreach ($field in @('missingCommit', 'missingVisible', 'invalidTimeline', 'detailsMissing', 'detailsMismatched')) {
        if ($Delivery.$field -ne 0) { "$field=$($Delivery.$field)，应为 0" }
    }
    $minimum = [Math]::Ceiling(95L * $Expected / 100.0)
    if ($Delivery.eligibleWithinTwoSeconds -lt $minimum -or $Delivery.eligibleWithinTwoSeconds -gt $Expected) {
        "两种起点下两秒内本人见券 $($Delivery.eligibleWithinTwoSeconds)/$Expected，至少需要 $minimum"
    }
    $timed = @('actualSendToCommit', 'planToCommit', 'actualSendToDetail', 'planToDetail')
    foreach ($field in $timed + @('actualSendToReceipt', 'planToReceipt', 'actualSendToVisible', 'planToVisible')) {
        $metric = $Delivery.$field
        if ($metric.samples -ne $Expected -or $null -eq $metric.p95Ms -or $metric.p95Ms -lt 0) {
            "$field 样本或 P95 缺失"
        } elseif ($field -in $timed -and $metric.p95Ms -gt 2000) {
            "$field 的 P95=$($metric.p95Ms) 毫秒，超过 2000 毫秒"
        }
    }
}

function Test-QueueClockEvidence {
    param($Clock, [string]$Source)

    return $Clock.valid -eq $true -and $Clock.source -eq $Source -and
        $Clock.beforeSamples -gt 0 -and $Clock.duringSamples -gt 0 -and $Clock.afterSamples -gt 0 -and
        $Clock.sampleCount -eq ($Clock.beforeSamples + $Clock.duringSamples + $Clock.afterSamples) -and
        $null -ne $Clock.lowerClientOffsetMs -and $null -ne $Clock.upperClientOffsetMs -and
        $Clock.lowerClientOffsetMs -le $Clock.upperClientOffsetMs
}

function Get-QueueMilestoneFailures {
    param($Result, [int]$BurstRate, [int]$BurstSeconds, [int]$MixedSeconds, [switch]$UnitPool, [string]$ResultProtocol)

    if ($null -ne $Result.warmup -and ($Result.warmup.count -eq 0 -or $Result.warmup.overlap -eq $true)) {
        '零预热和重叠预热仅用于诊断'
    }
    $expected = $BurstRate * $BurstSeconds
    if ($Result.scenario -notin @('burst', 'mixed')) {
        if ($Result.targetMet -ne $true -or $Result.consistent -ne $true) { '业务数据一致性或服务时延未达标' }
        return
    }
    if ($Result.consistent -ne $true -or $Result.missingOrMismatchedHotFacts -ne 0) { '热门业务数据一致性核对失败' }
    if ($Result.deliveryEvidenceVersion -ne 2) { '缺少新版两秒本人见券证据' }
    if ($Result.resultProtocol -notin @('poll', 'wait', 'poll-with-voucher', 'wait-with-voucher') -or
            ($ResultProtocol -and $Result.resultProtocol -ne $ResultProtocol)) {
        '结果协议未记录或与本轮配置不一致'
    }

    $engine = if ($UnitPool) { 2 } else { 1 }
    if ($Result.claimEngineVersion -ne $engine) { "发放引擎应为 $engine" }
    if ($Result.burstRate -ne $BurstRate -or $Result.hotWindowDurationSeconds -ne $BurstSeconds) {
        '热门窗口的到达率或时长与配置不一致'
    }
    $expectedClock = if ($Result.sameHostClock -eq $true) { 'client-host' } else { 'docker-redis-time' }
    if (-not (Test-QueueClockEvidence $Result.commitClock $expectedClock)) {
        '缺少发券提交时钟的有效误差区间'
    }
    if (-not (Test-QueueClockEvidence $Result.databaseClock 'docker-redis-time')) {
        '缺少数据库时钟的有效误差区间'
    }
    if ($Result.strictHotWindowMet -ne $true -or $Result.sentInHotWindow -ne $expected) {
        "热门窗口内实际发送 $($Result.sentInHotWindow)/$expected"
    }
    foreach ($field in @('plannedHot', 'sentHot', 'accepted', 'decisions', 'issued', 'committedDecisionSamples')) {
        if ($Result.$field -ne $expected) { "$field=$($Result.$field)，应为 $expected" }
    }
    foreach ($field in @('rateLimitedHot', 'notSentHot', 'pendingOrUnknown', 'queryMismatch')) {
        if ($Result.$field -ne 0) { "$field=$($Result.$field)，应为 0" }
    }
    if ($Result.claimDispatch -eq 'SQL_INBOX') {
        if ($Result.environment.issueValues -and $Result.localIssueAudit.complete -ne $true) {
            '批量发券缺少通过的热门与门店逐单对账'
        }
        $audit = $Result.inboxAudit
        if ($audit.rows -ne $expected -or $audit.pending -ne 0 -or $audit.occupied -ne 0 -or
                $audit.missingDecision -ne 0) {
            'SQL 已受理记录、领取决定或待办名额的账目未闭环'
        }
    }
    if ($Result.allDecisionsDrainedWithin5s -ne $true -or $null -eq $Result.committedDrainMs -or
            $Result.committedDrainMs -lt 0 -or $Result.committedDrainMs -gt 5000) {
        '停止热门发压后 5 秒内未全部提交'
    }
    Get-QueueDeliveryFailures -Delivery $Result.hotDelivery -Expected $expected
    if ($Result.hotDelivery.planToReceipt.p95Ms -gt 200) { '按计划发起计的完整热门 202 P95 超过 200 毫秒' }
    $outcomes = $Result.livePolling.outcomes
    $outcomeNames = if ($outcomes -is [System.Collections.IDictionary]) { $outcomes.Keys } else { $outcomes.PSObject.Properties.Name }
    if ($outcomes.FULFILLED -ne $expected -or ($outcomeNames | Where-Object { $_ -notin @('FULFILLED', 'QUEUED', 'PROCESSING') })) {
        '热门结果请求存在错误，或成功终态次数与计划量不符'
    }

    $cohorts = @($Result.hotArrivalCohorts)
    if ($cohorts.Count -ne [Math]::Ceiling($BurstSeconds / 10.0)) { '计划到达分段数量不符' }
    for ($second = 0; $second -lt $BurstSeconds; $second += 10) {
        $duration = [Math]::Min(10, $BurstSeconds - $second)
        $cohort = $cohorts[$second / 10]
        if ($cohort.second -ne $second -or $cohort.durationSeconds -ne $duration) {
            "缺少第 $second 秒起的 $duration 秒到达分段"
            continue
        }
        Get-QueueDeliveryFailures -Delivery $cohort -Expected ($duration * $BurstRate) | ForEach-Object {
            "第 $second 秒起的 $duration 秒到达分段：$_"
        }
    }

    if ($BurstSeconds -ge 60) {
        $middle = $Result.sustainedInterval
        $duration = $BurstSeconds - 20
        if ($Result.sustainedThroughputMet -ne $true -or $middle.second -ne 10 -or
                $middle.durationSeconds -ne $duration -or $middle.committed -lt $duration * $BurstRate -or
                $null -eq $middle.outstandingAtStart -or $null -eq $middle.outstandingAtEnd -or
                $middle.outstandingAtEnd -gt $middle.outstandingAtStart) {
            '持续窗口中段实际提交吞吐不足，或已受理未提交数增加'
        }
        if ($UnitPool -and ($null -eq $Result.hotPoolRefillBatchesDuringWindow -or $Result.hotPoolRefillBatchesDuringWindow -lt 2)) {
            '持续窗口内缺少至少两次真实补货'
        }
    }

    $flows = @(@{Name='queued'; Count=$expected; Limit=200})
    if ($Result.scenario -eq 'mixed') {
        $flows += @(
            @{Name='direct'; Count=(30 * $MixedSeconds); Limit=500},
            @{Name='read'; Count=(20 * $MixedSeconds); Limit=200},
            @{Name='redeem'; Count=(10 * $MixedSeconds); Limit=300},
            @{Name='supplier'; Count=(2 * $MixedSeconds); Limit=$null}
        )
        if ($null -eq $Result.supplierRequestToVoucherP95Ms -or $Result.supplierRequestToVoucherP95Ms -gt 2000 -or
                $Result.supplierRequestToVoucherP95Ms -lt 0 -or $Result.supplierVouchersMatched -ne $true) {
            '供应商首领至出券 P95 超过 2000 毫秒，或供应商券核对失败'
        }
        if ($Result.redemptions -ne (10 * $MixedSeconds) -or $Result.missingOrMismatchedBusinessFacts -ne 0 -or
                $null -eq $Result.hotWindowRedemption.samples -or $Result.hotWindowRedemption.samples -le 0 -or
                $null -eq $Result.hotWindowRedemption.successfulP95Ms) {
            '门店业务核对失败，或缺少热门窗口内的核销指标'
        }
    }
    foreach ($flow in $flows) {
        $metrics = $Result.flows.($flow.Name)
        if ($metrics.planned -ne $flow.Count -or $metrics.valid -ne $flow.Count) {
            "$($flow.Name) 计划量或成功量不符，应为 $($flow.Count)"
        }
        if ($null -ne $flow.Limit -and ($null -eq $metrics.successfulP95Ms -or
                $metrics.successfulP95Ms -lt 0 -or $metrics.successfulP95Ms -gt $flow.Limit)) {
            "$($flow.Name) P95 缺失或超过 $($flow.Limit) 毫秒"
        }
    }
}

function Get-Queue600ProfileFailures {
    param($Result, [int]$BurstSeconds, [switch]$WarmupResults)

    $expectedMixedSeconds = switch ($BurstSeconds) {
        10 { 60 }
        60 { 100 }
    }
    if ($Result.scenario -ne 'mixed' -or $null -eq $expectedMixedSeconds -or
            $Result.mixedSeconds -ne $expectedMixedSeconds -or $Result.hotWindowOffsetSeconds -ne 20) {
        '600/s 验收须使用第 20 秒开始抢券的混合场景，门店/热门窗口为 60/10 或 100/60 秒'
    }
    if ($Result.feedbackMode -ne 'enforce') { '600/s 验收须启用反馈准入' }
    $warmup = $Result.warmup
    if ($warmup.count -ne 200 -or $warmup.overlap -eq $true -or $null -eq $warmup.rate -or $warmup.rate -le 0) {
        '每次独立启动须在另一个活动常规预热 200 笔，并记录预热速率'
    }
    if (($warmup.resultsEnabled -eq $true) -ne $WarmupResults.IsPresent) {
        '结果预热开关与本轮配置不一致'
    }
    if ($WarmupResults -and ($warmup.resultProtocol -ne $Result.resultProtocol -or
            $warmup.resultCount -ne $warmup.count -or $warmup.resultsVerified -ne $warmup.count -or
            $warmup.resultRequests -lt $warmup.count -or $warmup.resultOutcomes.FULFILLED -ne $warmup.count)) {
        '结果预热须使用本轮协议，且全部预热用户均已核对本人券详情'
    }
    if ($Result.environment.loadLayout -ne 'driver-and-store-api-separate') {
        '600/s 验收缺少发压进程独立部署的证据，需将发压进程与门店 API 分开部署'
    }
    $durability = $Result.environment.mysqlDurability
    if ($durability.innodbFlushLogAtTrxCommit -ne 1 -or $durability.binaryLogEnabled -ne 1 -or
            $durability.syncBinlog -ne 1 -or [string]::IsNullOrWhiteSpace($durability.innodbFlushMethod)) {
        '600/s 验收须记录 MySQL 事务提交和 binlog 同步刷盘配置'
    }
    if ($Result.claimDispatch -ne 'SQL_INBOX' -and $Result.environment.rocketMqFlushDiskType -ne 'SYNC_FLUSH') {
        'Broker 受理验收须记录 RocketMQ 同步刷盘配置'
    }
    $actual = 0
    for ($second = 0; $second -lt $BurstSeconds; $second++) {
        $planned = $Result.hotPlannedBySecond."$second"
        $sent = $Result.hotSendsBySecond."$second"
        if ($planned -ne 600 -or $null -eq $sent -or $sent -lt 570 -or $sent -gt 630) {
            "热门窗口第 $second 秒应计划 600 笔、实发 570 至 630 笔，实际计划 $planned、实发 $sent"
        }
        $actual += $sent
    }
    if ($actual -ne $Result.sentInHotWindow -or $null -eq $Result.hotDispatchP95Ms -or $Result.hotDispatchP95Ms -lt 0) {
        '逐秒实发量与窗口内总量不符，或缺少发压调度延迟'
    }
}

function Get-Queue600SeriesFailures {
    param([object[]]$Rows, [int]$Rounds, [int[]]$Durations)

    foreach ($duration in $Durations) {
        $window = @($Rows | Where-Object { $_.hotWindowDurationSeconds -eq $duration -and $_.round -eq 1 })
        $starts = @($window | ForEach-Object { $_.startEpochMs } | Where-Object { $_ -gt 0 } | Select-Object -Unique)
        if ($Rounds -lt 3 -or $window.Count -ne $Rounds -or $starts.Count -ne $Rounds) {
            "${duration} 秒窗口需要至少三次独立启动，每次取首轮混合报告"
        }
    }
    if ($Rows.Count -ne $Rounds * $Durations.Count) { '混合报告总轮数与独立启动计划不一致' }
    if ($Rows | Where-Object { $_.warmup.count -ne 200 -or $_.warmup.overlap -eq $true }) {
        '600/s 各窗口的所有轮次均须常规预热 200 笔'
    }
    $inboxRows = @($Rows | Where-Object { $_.claimDispatch -eq 'SQL_INBOX' })
    if ($inboxRows.Count -gt 0) {
        $settings = @($inboxRows | ForEach-Object {
            "$($_.inboxAdmissionBatchSize)/$($_.inboxAdmissionBatchWindowMs)"
        } | Select-Object -Unique)
        $integrated = @($Rows | Where-Object { $_.environment.integratedClaimFlow -eq $true })
        $allowed = if ($integrated.Count -eq $Rows.Count) { '^([1-9]|[12][0-9]|3[0-2])/[0-5]$' } else { '^([1-9]|1[0-6])/[0-5]$' }
        if ($inboxRows.Count -ne $Rows.Count -or $settings.Count -ne 1 -or $settings[0] -notmatch $allowed) {
            '600/s 的 SQL 受理批量和收集窗口必须记录且各轮相同'
        }
        if ($integrated.Count) {
            $workerSizes = @($Rows | ForEach-Object { $_.workerBatchSize } | Select-Object -Unique)
            if ($integrated.Count -ne $Rows.Count -or $workerSizes.Count -ne 1 -or $workerSizes[0] -notin (1..32) -or
                    @($Rows | Where-Object { $_.environment.resultVoucherBatchSize -notin (1..32) -or
                        $_.environment.directPermitScope -ne 'transaction' -or $_.resultProtocol -ne 'wait-with-voucher' -or
                        $_.environment.flowPeersVerified -ne $true }).Count) {
                '联合候选须各进程配置验证通过，且跨轮使用相同的发券、详情批量、等待协议及事务许可'
            }
        }
    }
    $hashes = @($Rows | ForEach-Object { [string]$_.workerJarSha256 } | Select-Object -Unique)
    $environments = @($Rows | ForEach-Object { $_.environment | ConvertTo-Json -Depth 10 -Compress } | Select-Object -Unique)
    $warmupRates = @($Rows | ForEach-Object { $_.warmup.rate } | Select-Object -Unique)
    $warmupResultModes = @($Rows | ForEach-Object { $_.warmup.resultsEnabled -eq $true } | Select-Object -Unique)
    $protocols = @($Rows | ForEach-Object { $_.resultProtocol } | Select-Object -Unique)
    if ($hashes.Count -ne 1 -or $hashes[0] -notmatch '^[a-f0-9]{64}$' -or $environments.Count -ne 1 -or
            $Rows.Count -eq 0 -or $null -eq $Rows[0].environment.dockerCpuCount -or $null -eq $Rows[0].environment.mysqlDurability) {
        '600/s 各窗口的所有轮次须使用同一构建和资源配置，并留存环境证据'
    }
    if ($warmupRates.Count -ne 1 -or $warmupRates[0] -le 0 -or $protocols.Count -ne 1 -or
            $protocols[0] -notin @('poll', 'wait', 'poll-with-voucher', 'wait-with-voucher')) {
        '600/s 各窗口的所有轮次须使用同一预热速率和结果协议'
    }
    if ($warmupResultModes.Count -ne 1) { '600/s 各窗口的所有轮次须采用相同的结果预热配置' }
}
