# 等待 RocketMQ 注册完成，再创建业务主题和消费者组。
param([string[]]$ComposeFiles = @('compose.yaml'),
    [ValidatePattern('^[a-z0-9][a-z0-9_-]{0,62}$')][string]$Project = 'voucherflow-local',
    [switch]$UnitPool)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'compose-context.ps1')
$compose = Get-ProjectComposeArguments -ComposeFiles $ComposeFiles -Project $Project
$projectRoot = Split-Path -Parent $PSScriptRoot
Push-Location $projectRoot
try {
    $ready = $false
    for ($attempt = 0; $attempt -lt 30; $attempt++) {
        $cluster = docker @compose exec -T broker sh mqadmin clusterList -n namesrv:9876 2>&1
        if ($LASTEXITCODE -eq 0 -and ($cluster -join "`n") -match 'voucherflow-broker') { $ready = $true; break }
        Start-Sleep -Seconds 2
    }
    if (!$ready) { throw 'RocketMQ broker registration did not become ready.' }
    $routes = [ordered]@{ vf_claim_requests = 'vf_claim_workers' }
    if ($UnitPool) { $routes['vf_claim_unit_requests'] = 'vf_claim_unit_workers' }
    foreach ($topic in $routes.Keys) {
        $group = $routes[$topic]
        docker @compose exec -T broker sh mqadmin updateTopic -n namesrv:9876 -c VoucherFlowCluster -t $topic -a '+message.type=NORMAL'
        if ($LASTEXITCODE -ne 0) { throw "Cannot provision $topic" }
        docker @compose exec -T broker sh mqadmin updateSubGroup -n namesrv:9876 -c VoucherFlowCluster -g $group -m true -r 5
        if ($LASTEXITCODE -ne 0) { throw "Cannot provision $group" }
        # gRPC POP 默认从队尾初始化。主题尚未写入时，为每个分区持久化零位点。
        $topicStatus = @(docker @compose exec -T broker sh mqadmin topicStatus -n namesrv:9876 -t $topic 2>&1)
        $offsets = @($topicStatus | ForEach-Object {
            if ($_ -match '^\s*voucherflow-broker\s+\d+\s+\d+\s+(\d+)') { [long]$Matches[1] }
        })
        if ($LASTEXITCODE -ne 0 -or !$offsets.Count) { throw "Cannot inspect $topic offsets" }
        if (($offsets | Measure-Object -Maximum).Maximum -eq 0) {
            $initialized = @(docker @compose exec -T broker sh mqadmin resetOffsetByTime -n namesrv:9876 -t $topic -g $group -s 0 2>&1)
            if ($LASTEXITCODE -ne 0 -or @($initialized -match '^\s*voucherflow-broker\s+\d+\s+0\s*$').Count -ne $offsets.Count) {
                throw "Cannot initialize all $topic queues at offset zero"
            }
        }
    }
    Write-Host 'RocketMQ topics and consumer groups are ready. Existing consumer offsets are preserved.'
} finally { Pop-Location }
