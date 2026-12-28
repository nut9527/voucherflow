# 每次调用压测驱动只产生一轮、独立部署。诊断组保留原判据，但不能混入候选的六轮成绩。
function Get-UnifiedClaimPlan {
    param([switch]$Compare, [string]$Engine, [switch]$Split, [string]$Policy)
    $baselineDone = $false
    if ($Compare) {
        $Engine = 'nginx'
        $Split = $true
        $Policy = 'balanced'
        foreach ($variant in 'node','nginx','reads') {
            @{ Group=$variant; Hot=10; Engine=if ($variant -eq 'node') {'node'} else {'nginx'}
                Separate=$variant -eq 'reads'; Policy='legacy' }
        }
    }
    # 两个窗口三次独立启动。交错顺序避免长窗口总是最后运行。
    foreach ($duration in 10,60,60,10,10,60) {
        @{ Group='candidate'; Hot=$duration; Engine=$Engine; Separate=[bool]$Split; Policy=$Policy }
        if ($Compare -and $duration -eq 60 -and !$baselineDone) {
            @{ Group='node'; Hot=60; Engine='node'; Separate=$false; Policy='legacy' }
            $baselineDone = $true
        }
    }
}

function Test-UnifiedCompilationScope {
    param($Scope, [switch]$WorkerTier1, [switch]$ApiTier1)
    # 独立结果部署包含三个 API 和三个 Worker，逐个核对进程上报的实际配置。
    if ($Scope.verified -ne $true -or $Scope.peers.PSObject.Properties.Name.Count -ne 6) { return $false }
    foreach ($name in 'hot-api','store-api','result-api','worker-1','worker-2','worker-3') {
        $peer = $Scope.peers."queued-$name.log"
        $limited = if ($name -like 'worker-*') { $WorkerTier1 } else { $ApiTier1 }
        $level = if ($limited) { 1 } else { 4 }
        if ($peer.tieredCompilation -ne $true -or $peer.tieredStopAtLevel -ne $level) { return $false }
    }
    return $true
}

function Test-UnifiedCommitSamples {
    param($Samples)
    # 只有预热留下的累计值或单个采样时，无法复算本轮服务端 COMMIT 均值。
    $usable = @($Samples | Where-Object {
        $_.mode -eq 'COMMIT_IO' -and $_.logFileIo.Count -eq 2 -and
        $null -ne $_.explicitCommit.attempts -and $null -ne $_.explicitCommit.totalMs
    })
    return $usable.Count -ge 2 -and $usable[-1].offsetMs -gt $usable[0].offsetMs -and
        $usable[-1].explicitCommit.attempts -gt $usable[0].explicitCommit.attempts -and
        $usable[-1].explicitCommit.totalMs -gt $usable[0].explicitCommit.totalMs
}

function Test-UnifiedRedisStartupTimeout {
    param([string]$Directory)
    if (!(Test-Path -LiteralPath $Directory -PathType Container) -or
            (Test-Path -LiteralPath (Join-Path $Directory 'result.json'))) { return $false }
    foreach ($log in Get-ChildItem -LiteralPath $Directory -Filter 'queued-*.log' -File) {
        if ((Select-String -LiteralPath $log.FullName -SimpleMatch 'Application run failed' -Quiet) -and
                (Select-String -LiteralPath $log.FullName -SimpleMatch 'RedisCommandTimeoutException: Connection initialization timed out' -Quiet)) {
            return $true
        }
    }
    return $false
}

function Invoke-UnifiedClaimSeries {
    param([hashtable]$Common, [switch]$Compare, [string]$Engine, [switch]$Split, [string]$Policy,
        [switch]$Fresh, [string]$Image, [hashtable]$ExpectedImages, [string]$JarHash, [string]$Build, [switch]$Offline)
    . (Join-Path $PSScriptRoot 'queue-capacity-milestone.ps1')
    . (Join-Path $PSScriptRoot '../lib/project-runtime.ps1')
    $project = Get-VfProjectRoot
    $series = Join-Path $project ('.local/perf/unified-' + [guid]::NewGuid().ToString('N'))
    New-Item -ItemType Directory -Path $series | Out-Null
    $jobs = @(Get-UnifiedClaimPlan -Compare:$Compare -Engine $Engine -Split:$Split -Policy $Policy)
    $rate = if ($Fresh) { 30 } else { 0 }
    $accepted = [Collections.Generic.List[object]]::new()
    $records = [Collections.Generic.List[object]]::new()
    $gatewayImages = @{}
    foreach ($engineName in @($jobs.Engine | Select-Object -Unique)) {
        $version = if ($engineName -eq 'node') { '22.14.0' } else { '1.28.0' }
        $gatewayImages[$engineName] = docker image inspect --format '{{.Id}}' "public.ecr.aws/docker/library/${engineName}:$version-alpine"
        if ($LASTEXITCODE -or !$gatewayImages[$engineName]) { throw "缺少网关镜像 $engineName" }
    }
    Write-Host "UNIFIED series=$series"
    foreach ($job in $jobs) {
        $seconds = $job.Hot
        $mixed = if ($seconds -eq 10) { 60 } else { 100 }
        $options = $Common.Clone()
        $options.SqlFeedbackPolicy = $job.Policy
        $options.ResultApiConnections = if ($job.Separate) { 2 } else { 0 }
        $files = @{
            gatewayScriptSha256 = if ($job.Engine -eq 'node') { 'deploy/gateway/server.mjs' } else { 'deploy/gateway/nginx-bench.conf' }
            gatewayClientScriptSha256 = 'scripts/p0/socket-peer.mjs'
        }
        if ($job.Engine -eq 'nginx') {
            $files.lookupSha256 = if ($job.Separate) { 'deploy/gateway/lookup-recovery.inc' } else { 'deploy/gateway/lookup-hot.inc' }
        }
        if ($job.Separate) { $files.resultOverlaySha256 = 'deploy/bench/compose.claim-result-bench.yaml' }
        if ($options.WorkerTier1) { $files.workerTierOverlaySha256 = 'deploy/bench/compose.claim-worker-tier1-bench.yaml' }
        if ($options.ApiTier1) { $files.apiTierOverlaySha256 = 'deploy/bench/compose.claim-api-tier1-bench.yaml' }
        $hashes = @{}
        foreach ($key in $files.Keys) { $hashes[$key] = (Get-FileHash -LiteralPath (Join-Path $project $files[$key])).Hash }
        Write-Host "UNIFIED start=$($records.Count+1)/$($jobs.Count) group=$($job.Group) engine=$($job.Engine) split=$($job.Separate) policy=$($job.Policy) hot=$seconds"
        # 只重试容器启动时 Redis 连接初始化超时。业务断言失败时保留原轮，不替换成绩。
        $startupRetry = $null
        for ($attempt = 1; $attempt -le 2; $attempt++) {
            $run = $null
            $executionFailed = $false
            try {
                & (Join-Path $PSScriptRoot '../measure-queue-capacity.ps1') @options -Rounds 1 -BurstSeconds $seconds -MixedSeconds $mixed `
                    -DeploymentImage $Image -BuildDirectory $Build -MavenOffline:$Offline -RoutingEntry gateway `
                    -GatewayClient node -GatewayEngine $job.Engine -GatewayPath bridge -NewClaimsPerSecond $rate `
                    -RunDirectory ([ref]$run) | Out-Null
            } catch {
                if (!$run) { throw }
                $executionFailed = $true
            }
            if ($run -notmatch '^\.local/perf/queued-capacity-\d{8}T\d{9}Z$') { throw '缺少本轮压测目录' }
            $casePath = Join-Path $project $run $options.Cases
            $file = Join-Path $casePath 'result.json'
            if ($attempt -eq 1 -and $executionFailed -and (Test-UnifiedRedisStartupTimeout $casePath)) {
                $startupRetry = $run
                Write-Warning "Redis 启动连接超时，保留 $run 并独立重启一次"
                continue
            }
            break
        }
        if (!(Test-Path -LiteralPath $file)) {
            $records.Add([ordered]@{ profile=$job; directory=$run; startupRetry=$startupRetry; failures=@('缺失本轮报告') })
            $records | ConvertTo-Json -Depth 8 -AsArray | Set-Content -LiteralPath (Join-Path $series 'rounds.json') -Encoding utf8
            Write-Warning "本轮未生成报告，记为失败 $run"
            continue
        }
        $rows = @(Get-Content -LiteralPath $file -Raw -Encoding utf8 | ConvertFrom-Json)
        if ($rows.Count -ne 1) { throw "不是独立首轮 $file" }
        $row = $rows[0]
        $actual = $row.environment.deployment
        $issues = @(Get-QueueGatewayFailures -Result $row -BurstSeconds $seconds -GatewayEngine $job.Engine `
            -GatewayPath bridge -NewClaimsPerSecond $rate -SqlAdmission enforce -SqlFeedbackPolicy $job.Policy)
        if ($executionFailed) { $issues += '压测驱动执行或一致性断言失败' }
        if ($job.Separate -and ($row.environment.workerTier1 -isnot [bool] -or
                $row.environment.workerTier1 -ne $options.WorkerTier1 -or
                $row.environment.apiTier1 -isnot [bool] -or $row.environment.apiTier1 -ne $options.ApiTier1 -or
                !(Test-UnifiedCompilationScope -Scope $row.compilationScope -WorkerTier1:($options.WorkerTier1) -ApiTier1:($options.ApiTier1)))) {
            $issues += '独立结果部署的三个 API 或三个 Worker 编译层级不符'
        }
        if ($options.MysqlLogSamples -and (!$row.environment.mysqlLogSamples -or
                !(Test-UnifiedCommitSamples $row.apiDiagnostics.mysqlSampleTimeline))) {
            $issues += '缺少 MySQL 提交与日志文件采样'
        }
        if ($actual.imageId -ne $ExpectedImages[$Image] -or $actual.supplierImageId -ne $ExpectedImages["$Image-supplier"] -or
                $actual.gatewayImageId -ne $gatewayImages[$job.Engine] -or $row.workerJarSha256 -ne $JarHash -or
                $job.Separate -ne ($row.environment.resultApiLayout -eq 'separate-result-api')) {
            $issues += '应用或网关制品、结果服务拓扑不符'
        }
        foreach ($key in $files.Keys) {
            if ($actual.$key -ne $hashes[$key] -or $hashes[$key] -ne (Get-FileHash -LiteralPath (Join-Path $project $files[$key])).Hash) {
                $issues += "制品摘要不匹配 $key"
            }
        }
        $plan = node (Join-Path $project 'scripts/p0/routing-report.mjs') (Join-Path $project $run) | ConvertFrom-Json
        if ($LASTEXITCODE -or !$plan.runs[0].claim.plan.verified) { $issues += '逐请求连接计划不符' }
        $issues += @(Get-Queue600ProfileFailures -Result $row -BurstSeconds $seconds -WarmupResults -Gateway)
        $issues += @(Get-QueueMilestoneFailures -Result $row -BurstRate 600 -BurstSeconds $seconds -MixedSeconds $mixed -UnitPool -ResultProtocol 'wait-with-voucher')
        $issues = @($issues | Select-Object -Unique)
        if ($job.Group -eq 'candidate') {
            # 逐笔明细保存在原报告，跨轮复算只保留核账汇总与验收字段。
            $row.applicationAudit.PSObject.Properties.Remove('details')
            foreach ($key in 'resourceWindow','openingResourceSamples','redisServerDiagnostics','clockComparison') {
                $row.PSObject.Properties.Remove($key)
            }
            $accepted.Add($row)
        }
        $records.Add([ordered]@{ profile=$job; directory=$run; startupRetry=$startupRetry; sha256=(Get-FileHash -LiteralPath $file).Hash
            timelineSha256=$plan.runs[0].timelineSha256; connectionsVerified=$plan.runs[0].claim.plan.verified; failures=$issues })
        $records | ConvertTo-Json -Depth 8 -AsArray | Set-Content -LiteralPath (Join-Path $series 'rounds.json') -Encoding utf8
        Write-Host "UNIFIED result=$run issued=$($row.issued)/$($row.plannedHot) timely=$($row.hotDelivery.eligibleWithinTwoSeconds) issues=$($issues.Count)"
        if ($issues.Count) { Write-Warning "首项失败 $($issues[0])。完整判据见 rounds.json" }
        Write-Output $run
    }
    $failures = @(Get-Queue600SeriesFailures -Rows $accepted.ToArray() -Rounds 3 -Durations 10,60 -Gateway)
    $invalid = @($records | Where-Object { $_.profile.Group -eq 'candidate' -and $_.failures.Count })
    $passed = !$failures.Count -and !$invalid.Count -and $accepted.Count -eq 6
    [ordered]@{passed=$passed; rounds=$accepted.Count; failedRounds=$invalid.Count; failures=$failures} |
        ConvertTo-Json -Depth 6 | Set-Content -LiteralPath (Join-Path $series 'verdict.json') -Encoding utf8
    if (!$passed) { throw "统一入口验收未通过，分轮报告见 $series" }
    Write-Host "统一入口验收通过 $series"
}
