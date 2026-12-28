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
    # 原固定偏移有冲突时，只有整轮连续的前后 TIME 读数能另行提供保守外界。
    $coverage = $Result.redisTimeCoverage
    $raw = $Result.clockDiagnostics.redis
    if ($coverage.model -eq 'bracket' -or ($raw.firstConflict -and $Result.databaseClock.valid)) {
        if ($coverage.model -ne 'bracket' -or $coverage.error -or $Result.sameHostClock -or
                !$raw.firstConflict -or $raw.bounds.valid -ne $false -or
                $raw.bounds.sampleCount -ne $Result.databaseClock.sampleCount -or
                $coverage.maxSpanNs -le 0 -or $coverage.maxSpanNs -gt 250000000 -or
                $coverage.readings -lt (1 + 4 * $MixedSeconds) -or
                $null -eq $coverage.leadNs -or $null -eq $coverage.tailNs -or
                $coverage.leadNs -lt 0 -or $coverage.tailNs -lt 0 -or
                $null -eq $coverage.lowerMs -or $null -eq $coverage.upperMs -or
                ($coverage.upperMs - $coverage.lowerMs) * 1000000 -lt $coverage.maxSpanNs -or
                $coverage.lowerMs -ne $Result.databaseClock.lowerClientOffsetMs -or
                $coverage.upperMs -ne $Result.databaseClock.upperClientOffsetMs -or
                $coverage.lowerMs -ne $Result.commitClock.lowerClientOffsetMs -or
                $coverage.upperMs -ne $Result.commitClock.upperClientOffsetMs) {
            '跨时钟采样覆盖不足或外界不一致'
        }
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
        # 独立证据只能揭示矛盾，不得把未达到原保守门槛的轮次改判为通过。
        $observations = @($Result.mixedCommitSnapshots.verdict, $Result.jointCommitEvidence.verdict)
        if ('CONFLICT' -in $observations -or ($Result.sustainedThroughputMet -and 'SHORTFALL' -in $observations)) {
            '持续窗口主库快照与提交证据冲突'
        }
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

function Get-QueueGatewayFailures {
    param($Result, [int]$BurstSeconds, [string]$GatewayEngine, [string]$GatewayPath,
        [int]$NewClaimsPerSecond, [string]$SqlAdmission, [string]$SqlFeedbackPolicy)

    # 独立核对实际路由、后端角色和客户端请求次数。不能仅凭 HTTP 成功或网关配置判定。
    $hot = 600 * $BurstSeconds
    $store = if ($BurstSeconds -eq 10) { 3720 } else { 6200 }
    $route = $Result.routing
    $e = $Result.environment
    $separate = $e.resultApiLayout -eq 'separate-result-api'
    $reads = $Result.livePolling.requests
    if ($route.entry -ne 'gateway' -or $route.bypassed -ne 0 -or $route.missingGateway -ne 0) {
        '存在绕过统一网关的请求或缺少网关证据'
    }
    foreach ($field in 'misrouted','roleMismatch','resultRoleMismatch','missingId','duplicateId','socketMismatch') {
        if ($route.$field -ne 0) { "统一网关路由核对失败 $field=$($route.$field)" }
    }
    # 限流和未确认请求没有回执。路由按实际受理量核对，全量受理由业务判据单独检查。
    if ($route.counts.'request.hot' -ne $hot -or $route.counts.'request.normal' -ne $store -or
            $reads -lt $Result.accepted -or $route.counts.'result.hot' -ne $reads) {
        '网关热门申请、门店请求或本人结果请求数量与客户端记录不符'
    }
    $expectedHot = if ($separate) { $hot } else { $hot + $reads }
    if ($route.missingBackend -ne 0 -or $route.backend.hot -ne $expectedHot -or
            $route.backend.store -ne $store -or ($separate -and $route.backend.result -ne $reads) -or
            (!$separate -and $route.backend.result -notin @($null, 0))) {
        '网关后端样本缺失或角色计数不符'
    }
    if ($Result.resultProtocol -ne 'wait-with-voucher' -or $route.receiptUrlsChecked -ne $Result.accepted -or
            $route.receiptUrlMismatch -ne 0) { '受理回执取券地址或本人取券协议核对失败' }
    if ($Result.hotDelivery.actualSendToReceipt.p95Ms -gt 200) { '按实际派发计的完整热门 202 P95 超过 200 毫秒' }
    $probe = $Result.gatewayExercise
    if ($probe.claim -ne 202 -or $probe.oldUrl -ne 200 -or $probe.oldTicketVerified -ne $true -or
            $probe.recoveryReads -ne 2 -or $probe.blockedPost -ne 503 -or ($separate -and $probe.isolatedRead -ne 200) -or
            $probe.redemptions -ne 50 -or $null -eq $probe.redeemP95Ms -or $probe.redeemP95Ms -lt 0 -or $probe.redeemP95Ms -gt 300) {
        '旧票据、入口故障恢复或核销探针未通过'
    }
    $plan = $Result.connectionPlan
    if ($e.gatewayEngine -notin 'node','nginx' -or ($GatewayEngine -and $e.gatewayEngine -ne $GatewayEngine) -or
            $e.gatewayPath -notin 'host','bridge' -or ($GatewayPath -and $e.gatewayPath -ne $GatewayPath) -or
            $e.gatewayWorkers -ne 1 -or $e.gatewayClient -ne 'node' -or $plan.nodeVersion -ne '22.14.0' -or $plan.warmSockets -ne 256 -or
            $plan.freshPerSecond -notin 0,30 -or
            ($PSBoundParameters.ContainsKey('NewClaimsPerSecond') -and $plan.freshPerSecond -ne $NewClaimsPerSecond)) {
        '网关、客户端版本或固定连接计划缺失或与配置不一致'
    }
    if ($Result.claimDispatch -ne 'SQL_INBOX' -or $e.sqlAdmissionVerified -ne $true -or
            $e.sqlAdmissionMode -ne 'enforce' -or ($SqlAdmission -and $e.sqlAdmissionMode -ne $SqlAdmission) -or
            $e.sqlFeedbackPolicy -notin 'legacy','balanced' -or ($SqlFeedbackPolicy -and $e.sqlFeedbackPolicy -ne $SqlFeedbackPolicy)) {
        '未验证 SQL 准入与反馈策略，或实际模式与配置不一致'
    }
    if ($Result.warmup.rate -ne 600 -or $Result.warmup.resultsEnabled -ne $true -or
            $e.integratedClaimFlow -ne $true -or $e.flowPeersVerified -ne $true -or $e.issueValues -ne $true) {
        '统一入口预热或联合配置未通过'
    }
    $audit = $Result.applicationAudit
    if ($Result.localIssueAudit.complete -ne $true -or $audit.integrityAlerts -ne 0 -or
            $audit.planned -ne $hot -or $audit.distinctUsers -ne $hot -or $audit.orphanUsers -ne 0 -or
            $audit.counts.ISSUED -ne $hot -or $audit.statusCounts.'202' -ne $hot -or
            $Result.distinctAccepted -ne $hot -or $Result.committedVoucherSamples -ne $hot -or
            $Result.decidedWithoutReceipt -ne 0 -or $Result.missingAccepted -ne 0) {
        '热门用户、受理、订单与券未逐笔闭环'
    }
    if ($e.redisAof -ne $true) { '缺少 Redis AOF 已启用的运行时证据' }
    $d = $e.deployment
    if ($e.driverFixtureConnections -ne 1 -or $e.apiGeneralConnections -ne 7 -or $e.apiRedemptionConnections -ne 2 -or
            $e.hotApiConnections -ne 6 -or $e.resultApiLayout -notin 'separate-result-api','shared-with-hot-api' -or
            ($separate -and ($e.hotApiGeneralConnections -ne 4 -or $e.resultApiGeneralConnections -ne 2)) -or
            (!$separate -and ($e.hotApiGeneralConnections -ne 6 -or $e.resultApiGeneralConnections -notin @($null, 0))) -or
            $e.workerTotalConnections -ne 24 -or $d.replicas -ne $Result.workers -or
            ($Result.workers * $Result.workerPoolSizePerJvm) -ne 24) {
        '40 条主库连接的驱动、门店、热门、结果与 Worker 分配不符'
    }
    foreach ($field in 'imageId','supplierImageId','supplierDbImageId','gatewayImageId') {
        if ($d.$field -notmatch '^sha256:[a-f0-9]{64}$') { "缺少部署镜像编号 $field" }
    }
    if ($Result.workerJarSha256 -notmatch '^[a-f0-9]{64}$' -or
            $d.gatewayScriptSha256 -notmatch '^[a-f0-9]{64}$' -or $d.gatewayClientScriptSha256 -notmatch '^[a-f0-9]{64}$' -or
            ($e.gatewayEngine -eq 'nginx' -and $d.lookupSha256 -notmatch '^[a-f0-9]{64}$') -or
            ($separate -and ($d.resultImageId -ne $d.imageId -or $d.resultOverlaySha256 -notmatch '^[a-f0-9]{64}$'))) {
        '缺少统一入口制品摘要，或结果服务与应用镜像不符'
    }
}

function Get-Queue600ProfileFailures {
    param($Result, [int]$BurstSeconds, [switch]$WarmupResults, [switch]$Gateway)

    $expectedMixedSeconds = switch ($BurstSeconds) {
        10 { 60 }
        60 { 100 }
    }
    if ($Result.scenario -ne 'mixed' -or $null -eq $expectedMixedSeconds -or
            $Result.mixedSeconds -ne $expectedMixedSeconds -or $Result.hotWindowOffsetSeconds -ne 20) {
        '600/s 验收须使用第 20 秒开始抢券的混合场景，门店/热门窗口为 60/10 或 100/60 秒'
    }
    if ($Gateway) { Get-QueueGatewayFailures -Result $Result -BurstSeconds $BurstSeconds }
    elseif ($Result.feedbackMode -ne 'enforce') { '600/s 验收须启用反馈准入' }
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
    param([object[]]$Rows, [int]$Rounds, [int[]]$Durations, [switch]$Gateway)

    if ($Gateway) {
        # 支持从保存的报告独立复算，不能因调用方漏做单轮检查而把失败轮算成通过。
        $starts = @($Rows | ForEach-Object { $_.startEpochMs } | Where-Object { $_ -gt 0 } | Select-Object -Unique)
        if (($Durations | Sort-Object) -join ',' -ne '10,60' -or $starts.Count -ne $Rows.Count) {
            '统一入口必须同时核实 10 和 60 秒窗口，各轮独立启动'
        }
        $plans = @($Rows | ForEach-Object { $_.connectionPlan.freshPerSecond } | Select-Object -Unique)
        if ($plans.Count -ne 1) { '统一入口各轮固定连接计划不一致' }
        foreach ($row in $Rows) {
            $seconds = $row.hotWindowDurationSeconds
            if ($seconds -notin 10,60) { '统一入口窗口时长不符'; continue }
            $issues = @(
                Get-QueueMilestoneFailures -Result $row -BurstRate 600 -BurstSeconds $seconds `
                    -MixedSeconds $row.mixedSeconds -UnitPool -ResultProtocol 'wait-with-voucher'
                Get-Queue600ProfileFailures -Result $row -BurstSeconds $seconds -WarmupResults -Gateway
            )
            foreach ($issue in $issues) { "$seconds 秒窗口启动时间 $($row.startEpochMs) $issue" }
        }
    }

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
