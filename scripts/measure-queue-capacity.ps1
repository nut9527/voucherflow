# 在相同的消费端数据库连接总额下，逐档比较领取结果轮询与消费速率。
param(
    [ValidatePattern('^(fixed|adaptive)-([1-9]|[12][0-9]|3[0-2])x[1-9][0-9]{0,4}$')]
    [string[]]$Cases = @('fixed-1x80','adaptive-1x80','adaptive-2x40','adaptive-2x60','adaptive-2x80'),
    [ValidateRange(1,10)][int]$Rounds = 3,
    [ValidateRange(1,64)][int]$ApiConnections = 16,
    [switch]$SeparateStoreApi,
    [ValidateRange(0,64)][int]$HotApiConnections = 0,
    [ValidateRange(0,63)][int]$ResultApiConnections = 0,
    [switch]$HotApiVirtualThreads,
    [ValidateRange(0,64)][int]$HotApiProcessors = 0,
    [ValidateRange(0,64)][int]$WorkerProcessors = 0,
    [switch]$DockerPeers,
    [ValidateRange(1,32)][int]$WorkerConnections = 6,
    [ValidateSet('burst','mixed','soldout','overload')][string[]]$Scenarios = @('mixed'),
    [ValidateRange(1,2000)][int]$BurstRate = 200,
    [ValidateRange(1,120)][int]$BurstSeconds = 10,
    [ValidateRange(1,180)][int]$MixedSeconds = 60,
    [ValidateRange(1,8192)][int]$Inflight = 256,
    [ValidateRange(1,32)][int]$Buckets = 8,
    [ValidateRange(1,2000)][int]$WarmupCount = 200,
    [ValidateRange(1,1000)][int]$WarmupRate = 40,
    [switch]$WarmupResults,
    [ValidateRange(1,32)][int]$ConsumerThreads = 4,
    [ValidateRange(1,32)][int]$WorkerReceiveBatchSize = 8,
    [ValidateRange(1,32)][int]$WorkerBatchSize = 1,
    [switch]$BucketGroups,
    [switch]$WriteIsolation,
    [switch]$StatusCache,
    [switch]$WaitForResult,
    [switch]$IncludeVoucher,
    [ValidateRange(1,32)][int]$ResultVoucherBatchSize = 1,
    [switch]$SingleLedger,
    [switch]$UnitPool,
    [switch]$SqlInbox,
    [ValidateRange(1,8192)][int]$InboxCapacity = 512,
    [ValidateRange(1,16)][int]$InboxAdmissionBatchSize = 16,
    [ValidateRange(0,5)][int]$InboxAdmissionBatchWindowMs = 5,
    [ValidateSet('fixed','observe','enforce')][string]$FeedbackMode = 'observe',
    [ValidateRange(4,10000)][int]$FeedbackMaxRate = 320,
    [ValidateRange(1,10000)][int]$ServiceRate = 80,
    [ValidateRange(1,120)][int]$QueueBudgetSeconds = 40,
    [ValidateRange(1,10000)][int]$QueuedRate = 1000,
    [ValidateRange(1,10000)][int]$QueuedBurst = 1000,
    [switch]$LockSamples,
    [switch]$RequireMilestone,
    [switch]$Both600Windows,
    [switch]$IngressDiagnostics,
    [switch]$WorkerDiagnostics,
    [switch]$ConnectionAttribution,
    [switch]$InitialPollBackoff,
    [switch]$MavenOffline,
    [ValidatePattern('^\.local/(?:[A-Za-z0-9_-]+/)*[A-Za-z0-9_-]+$')]
    [string]$BuildDirectory
)
$ErrorActionPreference = 'Stop'
if ($DockerPeers -and $HotApiConnections -eq 0) {
    throw 'DockerPeers 需要独立热门入口，设置 -HotApiConnections'
}
if ($HotApiConnections -eq 0 -and ($HotApiVirtualThreads -or $HotApiProcessors -gt 0)) {
    throw '热门 API 参数需要独立进程，设置 -HotApiConnections'
}
if ($ResultApiConnections -gt 0 -and $ResultApiConnections -ge $HotApiConnections) {
    throw '-ResultApiConnections 从 -HotApiConnections 中划拨，须为热门领取入口保留至少一个连接'
}
if ($SeparateStoreApi) {
    if ($HotApiConnections -eq 0) { throw '-SeparateStoreApi 需要通过 -HotApiConnections 启动独立热门入口' }
    $minimumApiConnections = if ($WriteIsolation) { 4 } else { 2 }
    if ($ApiConnections -lt $minimumApiConnections) {
        throw "-SeparateStoreApi 在当前配置下至少需要 -ApiConnections $minimumApiConnections，为发压端预留一个连接"
    }
    if ($ConnectionAttribution) { throw '-ConnectionAttribution 的连接采样需要门店 API 在测试 JVM 中运行' }
}
if (-not $UnitPool -and $WorkerBatchSize -gt 4) {
    throw 'WorkerBatchSize 超过 4 需要启用 -UnitPool'
}
if ($SqlInbox -and -not $UnitPool) {
    throw '-SqlInbox 需要启用 -UnitPool'
}
if ($Both600Windows -and (-not $RequireMilestone -or $BurstRate -ne 600 -or $Rounds -lt 3 -or
        $Scenarios.Count -ne 1 -or $Scenarios[0] -ne 'mixed' -or $FeedbackMode -ne 'enforce' -or
        $WarmupCount -ne 200 -or $PSBoundParameters.ContainsKey('BurstSeconds') -or $PSBoundParameters.ContainsKey('MixedSeconds'))) {
    throw '双窗口联合验收需要 -RequireMilestone -BurstRate 600 -Scenarios mixed -FeedbackMode enforce，至少三轮、预热 200 笔。窗口时长由脚本设置。'
}
foreach ($caseName in $Cases) {
    $workerCount = [int]($caseName.Split('-')[1].Split('x')[0])
    if ($WorkerConnections % $workerCount -ne 0) {
        throw "数据库连接总数 $WorkerConnections 无法平均分配给 $workerCount 个 Worker"
    }
}
if (($Scenarios -contains 'mixed' -or $Scenarios -contains 'overload') -and $MixedSeconds -lt $BurstSeconds) {
    throw '门店混合负载时长必须覆盖整个热门领券窗口'
}
. (Join-Path $PSScriptRoot 'project-runtime.ps1')
. (Join-Path $PSScriptRoot 'queue-capacity-milestone.ps1')
$run = '.local/perf/queued-capacity-' + [DateTime]::UtcNow.ToString('yyyyMMddTHHmmssfffZ')
$projectRoot = Split-Path -Parent $PSScriptRoot
$failed = @()
$formal600 = $RequireMilestone -and $BurstRate -eq 600
$starts = if ($formal600) { $Rounds } else { 1 }
$roundsPerStart = $Rounds / $starts
$profiles = if ($Both600Windows) {
    @{ Hot = 10; Mixed = 60 }
    @{ Hot = 60; Mixed = 100 }
} else { @{ Hot = $BurstSeconds; Mixed = $MixedSeconds } }
$scenariosForBenchmark = $Scenarios
if ($formal600 -and $Scenarios -contains 'mixed') {
    $scenariosForBenchmark = @('mixed') + @($Scenarios | Where-Object { $_ -ne 'mixed' })
}
$mavenOptions = @()
if ($MavenOffline) { $mavenOptions += '-o' }
$workerJar = 'target/voucherflow.jar'
if ($BuildDirectory) {
    $mavenOptions += "-Dvoucherflow.build.directory=$BuildDirectory"
    $workerJar = "$BuildDirectory/voucherflow.jar"
}
$resultProtocol = if ($WaitForResult) { 'wait' } else { 'poll' }
if ($IncludeVoucher) { $resultProtocol += '-with-voucher' }
$resultWaitEnabled = $WaitForResult.IsPresent.ToString().ToLowerInvariant()
$build = Invoke-ProjectMaven -MavenArguments ($mavenOptions + @('-DskipTests','package'))
if ($build -ne 0) { throw '压测应用构建失败' }
foreach ($caseName in $Cases) {
    $polling, $layout = $caseName.Split('-')
    $workers, $rate = $layout.Split('x')
    $pool = $WorkerConnections / [int]$workers
    $adaptive = ($polling -eq 'adaptive').ToString().ToLowerInvariant()
    $arguments = $mavenOptions + @(
        '-Dtest=QueuedClaimLoadCheck', "-Dvf.load.scenarios=$($scenariosForBenchmark -join ',')", "-Dvf.load.rounds=$roundsPerStart",
        '-Dvf.load.poll=true', '-Dvf.load.apiDiagnostics=true',
        "-Dvf.load.waitForResult=$resultWaitEnabled",
        "-Dvf.load.includeVoucher=$($IncludeVoucher.IsPresent.ToString().ToLowerInvariant())",
        "-Dvoucherflow.messaging.result-voucher-batch-size=$ResultVoucherBatchSize",
        "-Dvoucherflow.messaging.result-wait-enabled=$resultWaitEnabled",
        "-Dvf.load.ingressDiagnostics=$($IngressDiagnostics.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.workerDiagnostics=$(($WorkerDiagnostics.IsPresent -or $ConnectionAttribution.IsPresent).ToString().ToLowerInvariant())",
        "-Dvf.load.connectionAttribution=$($ConnectionAttribution.IsPresent.ToString().ToLowerInvariant())",
        "-Dvoucherflow.messaging.initial-poll-backoff=$($InitialPollBackoff.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.warmupCount=$WarmupCount", "-Dvf.load.warmupRate=$WarmupRate",
        "-Dvf.load.warmupResults=$($WarmupResults.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.burstRate=$BurstRate",
        "-Dvf.load.inflight=$Inflight", "-Dvf.load.buckets=$Buckets",
        "-Dvf.load.workerJar=$workerJar", "-Dvf.load.workers=$workers",
        "-Dvf.load.workerBatchSize=$WorkerBatchSize",
        "-Dvoucherflow.messaging.worker-receive-batch-size=$WorkerReceiveBatchSize",
        "-Dvoucherflow.messaging.consumer-threads=$ConsumerThreads",
        "-Dvf.load.bucketGroups=$($BucketGroups.IsPresent)", "-Dvf.load.singleLedger=$($SingleLedger.IsPresent)",
        "-Dvf.load.unitPool=$($UnitPool.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.sqlInbox=$($SqlInbox.IsPresent.ToString().ToLowerInvariant())",
        "-Dvoucherflow.messaging.inbox-capacity-per-campaign=$InboxCapacity",
        "-Dvoucherflow.messaging.inbox-admission-batch-size=$InboxAdmissionBatchSize",
        "-Dvoucherflow.messaging.inbox-admission-batch-window-ms=$InboxAdmissionBatchWindowMs",
        "-Dvf.load.hotApiPoolSize=$HotApiConnections",
        "-Dvf.load.resultApiConnections=$ResultApiConnections",
        "-Dvf.load.hotApiVirtualThreads=$($HotApiVirtualThreads.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.hotApiProcessors=$HotApiProcessors",
        "-Dvf.load.workerProcessors=$WorkerProcessors",
        "-Dvf.load.dockerPeers=$($DockerPeers.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.separateStoreApi=$($SeparateStoreApi.IsPresent.ToString().ToLowerInvariant())",
        "-Dspring.datasource.hikari.maximum-pool-size=$ApiConnections",
        "-Dvoucherflow.write-isolation.enabled=$($WriteIsolation.IsPresent.ToString().ToLowerInvariant())",
        "-Dvoucherflow.messaging.status-cache-enabled=$($StatusCache.IsPresent.ToString().ToLowerInvariant())",
        "-Dvoucherflow.messaging.feedback.mode=$FeedbackMode", "-Dvf.load.lockSamples=$($LockSamples.IsPresent)",
        "-Dvoucherflow.messaging.feedback.max-rate=$FeedbackMaxRate", "-Dvoucherflow.messaging.service-rate=$ServiceRate",
        "-Dvoucherflow.messaging.queue-budget=${QueueBudgetSeconds}s",
        "-Dvf.load.queuedRate=$QueuedRate", "-Dvf.load.queuedBurst=$QueuedBurst",
        "-Dvf.load.workerRate=$rate", "-Dvf.load.workerPoolSize=$pool",
        "-Dvoucherflow.messaging.status-poll-optimization=$adaptive"
    )
    $results = [System.Collections.Generic.List[object]]::new()
    foreach ($profile in $profiles) {
        $profileRoot = if ($Both600Windows) { "$run/$caseName/hot-$($profile.Hot)s" } else { "$run/$caseName" }
        $windowArgs = @("-Dvf.load.burstSeconds=$($profile.Hot)", "-Dvf.load.mixedSeconds=$($profile.Mixed)")
        for ($start = 1; $start -le $starts; $start++) {
            $directory = if ($formal600) { "$profileRoot/start-$start" } else { $profileRoot }
            $output = "$directory/result.json"
            Write-Host "运行 $caseName，报告写入 $output"
            $code = Invoke-ProjectMaven -MavenArguments ($arguments + $windowArgs + @("-Dvf.load.output=$output", 'surefire:test')) `
                -Environment @{ VF_CLAIM_RESULT_WAIT_ENABLED = $resultWaitEnabled }
            if ($code -ne 0) {
                $failed += "$caseName/$start"
                Write-Warning "压测执行或数据一致性检查失败，见 $output"
            }
            try {
                $report = Get-Content -LiteralPath (Join-Path $projectRoot $output) -Raw | ConvertFrom-Json
                if ($formal600 -and $Scenarios -contains 'mixed') {
                    $first = @($report | Where-Object scenario -eq 'mixed')
                    if ($first.Count -ne 1 -or $first[0].round -ne 1 -or $first[0].hotWindowDurationSeconds -ne $profile.Hot) {
                        throw '本次独立启动缺少唯一且时长正确的首轮混合报告'
                    }
                }
                foreach ($row in $report) { $results.Add($row) }
            } catch {
                $failed += "$caseName/$start"
                Write-Warning "未读取到有效的压测报告 $output。$($_.Exception.Message)"
            }
        }
        foreach ($scenario in $Scenarios) {
            $rows = @($results | Where-Object { $_.scenario -eq $scenario -and
                        (-not $Both600Windows -or $_.hotWindowDurationSeconds -eq $profile.Hot) })
            $passed = @($rows | Where-Object targetMet).Count
            Write-Host "$caseName $scenario 业务和服务目标通过 $passed/$Rounds 轮"
            $qualified = 0
            for ($index = 0; $index -lt $rows.Count; $index++) {
                $row = $rows[$index]
                $issues = @(Get-QueueMilestoneFailures -Result $row -BurstRate $BurstRate -BurstSeconds $profile.Hot `
                    -MixedSeconds $profile.Mixed -UnitPool:$UnitPool -ResultProtocol $resultProtocol)
                if ($formal600 -and $scenario -in @('burst','mixed')) {
                    $issues += @(Get-Queue600ProfileFailures -Result $row -BurstSeconds $profile.Hot -WarmupResults:$WarmupResults)
                }
                if ($issues.Count -eq 0) { $qualified++ }
                elseif ($RequireMilestone) {
                    $detail = $issues -join '。'
                    Write-Warning "$caseName $scenario 第 $($index + 1) 轮未通过验收。$detail"
                }
            }
            if ($scenario -in @('burst','mixed')) {
                Write-Host "$caseName $scenario 热门 $($profile.Hot) 秒通过两秒本人见券验收 $qualified/$Rounds 轮（$resultProtocol）"
            }
            if ($rows.Count -ne $Rounds -or ($RequireMilestone -and $qualified -ne $Rounds)) { $failed += "$caseName/$scenario" }
        }
    }
    if ($formal600 -and $Scenarios -contains 'mixed') {
        $rows = @($results | Where-Object scenario -eq 'mixed')
        $issues = @(Get-Queue600SeriesFailures -Rows $rows -Rounds $Rounds -Durations @($profiles | ForEach-Object { $_.Hot }))
        foreach ($issue in $issues) {
            $failed += "$caseName/mixed"
            Write-Warning $issue
        }
    }
}
Write-Output $run
if ($failed.Count) { throw "本次检查未通过的组包括 $(($failed | Select-Object -Unique) -join ', ')" }
