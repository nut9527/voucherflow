# 以部署用 Dockerfile 构建两份临时镜像，复用混合压测的报告与验收逻辑。
param(
    [ValidateSet('Both','Burst','Sustained','Legacy','Worker','Wakeup','Routing','SqlCapacity','Unified','UnifiedCompare')][string]$Window = 'Both',
    [ValidateSet('all','multi','soldout')][string]$CapacityCase = 'all',
    [ValidateSet('off','observe','enforce')][string]$SqlAdmission,
    [ValidateSet('single','split','gateway')][string]$Entry,
    [ValidateRange(1,8)][int]$GatewayWorkers = 1,
    [ValidateRange(0,4096)][int]$RoutingClaimConnections = 0,
    [ValidateSet('host','bridge','both','abba','native')][string]$GatewayPath,
    [ValidateSet('legacy','balanced','both')][string]$SqlFeedbackPolicy,
    [ValidateRange(0,500)][int]$DirectBurstWaitMs = 0,
    [ValidateSet(512,4096)][int]$WorkerSlots = 4096,
    [switch]$StoreProbe,
    [switch]$MysqlLogSamples,
    [ValidateRange(0,100000)][int]$MysqlGroupNoDelayCount = 0,
    [ValidateRange(0,512)][int]$InboxWakeupRows = 0,
    [switch]$BatchTrace,
    [switch]$StoreLockControl,
    [switch]$MavenOffline,
    [ValidatePattern('^\.local/tmp/[A-Za-z0-9_-]+$')][string]$BuildDirectory,
    [ValidateSet('java','node')][string]$GatewayClient = 'java',
    [ValidateSet('auto','reuse','fixed','both')][string]$ConnectionPlan = 'auto',
    [ValidateSet('96','192','abba')][string]$QuerySlots = '96',
    [ValidateSet('node','nginx')][string]$GatewayEngine = 'node',
    [switch]$SeparateResultApi,
    [switch]$VerifyAcceptance,
    [switch]$WorkerTier1,
    [switch]$ApiTier1
)
$ErrorActionPreference = 'Stop'
$unified = $Window -in 'Unified','UnifiedCompare'
if ($InboxWakeupRows -and !$unified) { throw '-InboxWakeupRows 仅用于统一入口验收' }
if ($MysqlLogSamples -and !$unified) { throw '-MysqlLogSamples 仅用于统一入口验收' }
if ($MysqlGroupNoDelayCount -and $Window -ne 'Unified') { throw '组提交提前结束等待仅用于单一 Unified 候选' }
if ($unified) {
    if (($Entry -and $Entry -ne 'gateway') -or ($GatewayPath -and $GatewayPath -ne 'bridge') -or
            ($SqlAdmission -and $SqlAdmission -ne 'enforce') -or $SqlFeedbackPolicy -eq 'both' -or
            $ConnectionPlan -eq 'both' -or $VerifyAcceptance -or
            $GatewayWorkers -ne 1 -or ($PSBoundParameters.ContainsKey('GatewayClient') -and $GatewayClient -ne 'node')) {
        throw '统一验收需要单网关、bridge 路径、Node 客户端、SQL enforce 和唯一连接计划'
    }
    if ($Window -eq 'UnifiedCompare' -and ($SqlFeedbackPolicy -or $PSBoundParameters.ContainsKey('GatewayEngine') -or $SeparateResultApi -or $WorkerTier1 -or $ApiTier1)) {
        throw 'UnifiedCompare 固定对照顺序。单一候选配置请使用 Unified'
    }
    $Entry = 'gateway'
    $GatewayPath = 'bridge'
    $GatewayClient = 'node'
    if ($ConnectionPlan -eq 'auto') { $ConnectionPlan = 'reuse' }
    if (!$SqlFeedbackPolicy) { $SqlFeedbackPolicy = 'balanced' }
    $SqlAdmission = 'enforce'
}
$capacityGateway = $Window -eq 'SqlCapacity' -and $Entry -eq 'gateway'
if ($ApiTier1 -and !$capacityGateway -and !($Window -eq 'Unified' -and $SeparateResultApi)) {
    throw 'API 一级编译对照需要统一网关和独立结果服务'
}
if ($capacityGateway -and (!$SeparateResultApi -or $ConnectionPlan -eq 'auto' -or
        $GatewayPath -notin 'host','bridge' -or $VerifyAcceptance)) {
    throw 'P4 网关验证需要独立结果服务、显式单路径和固定连接计划'
}
if ($VerifyAcceptance -and !$SeparateResultApi) { throw '受理故障验证仅用于独立结果部署' }
if ($WorkerTier1 -and !$SeparateResultApi) { throw 'Worker 一级编译对照仅用于独立结果部署' }
if ($SeparateResultApi -and $GatewayEngine -ne 'nginx') { throw '独立结果服务对照需要 -GatewayEngine nginx' }
if ($GatewayEngine -eq 'nginx' -and ((!$unified -and $Window -notin 'Routing','SqlCapacity') -or $Entry -ne 'gateway' -or
        $GatewayWorkers -ne 1 -or $GatewayPath -notin 'host','bridge','both','abba')) {
    throw 'Nginx 对照仅支持单进程 Routing gateway 和显式 Docker 网络路径'
}
if ($Entry -and $Window -ne 'Routing' -and !$capacityGateway -and !$unified) { throw 'Entry 只用于网关或入口对照' }
if ($GatewayPath -and ((!$unified -and $Window -notin 'Routing','SqlCapacity') -or $Entry -ne 'gateway')) {
    throw 'GatewayPath 只用于 Routing 或 SqlCapacity 的 gateway 模式'
}
if ($GatewayClient -eq 'node' -and !$GatewayPath) {
    throw 'GatewayClient node 需要 -Window Routing -Entry gateway 并指定 -GatewayPath'
}
if ($ConnectionPlan -ne 'auto' -and ($GatewayClient -ne 'node' -or $GatewayPath -notin 'abba','both','host','bridge')) {
    throw '固定连接计划需要 -Window Routing -Entry gateway -GatewayClient node 和显式网络路径'
}
if ($ConnectionPlan -ne 'auto' -and $GatewayPath -ne 'bridge') {
    $node = if ($env:VF_P0_NODE) { $env:VF_P0_NODE } else { 'node' }
    if ((& $node --version) -ne 'v22.14.0') { throw '请将 VF_P0_NODE 指向与容器一致的 Node 22.14.0' }
}
if ($QuerySlots -ne '96' -and ($Window -ne 'Routing' -or $Entry -ne 'single')) {
    throw '查询并发对照仅用于 -Window Routing -Entry single'
}
if ($GatewayPath -eq 'native' -and $GatewayWorkers -ne 1) { throw '宿主 Node 网关仅支持单进程' }
if ($SqlFeedbackPolicy -eq 'both' -and ($Window -ne 'SqlCapacity' -or $CapacityCase -ne 'multi' -or $SqlAdmission -ne 'enforce')) {
    throw '两种反馈策略对照请用 -Window SqlCapacity -CapacityCase multi -SqlAdmission enforce'
}
if ($RoutingClaimConnections -and $Window -ne 'Routing') { throw 'RoutingClaimConnections 仅用于入口诊断' }
if ($PSBoundParameters.ContainsKey('CapacityCase') -and $Window -ne 'SqlCapacity') {
    throw 'CapacityCase 只用于 SqlCapacity 部署验证'
}
if ($StoreLockControl) {
    if ($Window -ne 'Burst') { throw '门店锁等待对照只支持 Burst 单轮隔离实验' }
    $StoreProbe = $true
}
if ($StoreProbe -and $Window -notin @('Burst','Sustained')) {
    throw 'StoreProbe 只用于 Burst 或 Sustained 单轮诊断'
}
if ($BatchTrace -and $Window -ne 'Sustained') {
    throw 'BatchTrace 仅用于持续窗口的批次诊断'
}
if ($Window -ne 'Worker' -and $PSBoundParameters.ContainsKey('WorkerSlots')) {
    throw 'WorkerSlots 仅用于隔离的 Worker 消费实验'
}
. (Join-Path $PSScriptRoot 'lib/project-runtime.ps1')
$root = Get-VfProjectRoot
$temporary = Join-Path $root '.local/tmp'
$id = [guid]::NewGuid().ToString('N')
$tag = "vf-claim-check:$id"
$createBuild = !$BuildDirectory
if ($createBuild) { $BuildDirectory = ".local/tmp/compose-run-$id" }
$build = Join-Path $root $BuildDirectory
$work = Join-Path $temporary "compose-context-$id"
$created = @()
$images = @{}

function New-DeploymentImage([string]$Name, [string]$Source, [string]$Jar, [string]$Context) {
    $existing = docker image ls --quiet --filter "reference=$Name"
    if ($LASTEXITCODE -ne 0 -or $existing) { throw "无法确认镜像标签可用 $Name" }
    $target = New-Item -ItemType Directory -Path (Join-Path $Context 'target')
    Copy-Item -LiteralPath (Join-Path $Source 'Dockerfile') -Destination $Context
    Copy-Item -LiteralPath $Jar -Destination $target.FullName
    docker build --pull=false --network=none --tag $Name $Context | Out-Host
    if ($LASTEXITCODE -ne 0) { throw "镜像构建失败 $Name" }
    $imageId = docker image inspect --format '{{.Id}}' $Name
    if ($LASTEXITCODE -ne 0 -or !$imageId) { throw "无法确认镜像编号 $Name" }
    $images[$Name] = $imageId
}

foreach ($path in @((Join-Path $root '.local'), $temporary, $build)) {
    if ((Test-Path -LiteralPath $path) -and
            ((Get-Item -LiteralPath $path -Force).Attributes -band [IO.FileAttributes]::ReparsePoint)) {
        throw "构建路径不能经过链接 $path"
    }
}
try {
    $created += New-Item -ItemType Directory -Path $work
    if ($createBuild) { $created += New-Item -ItemType Directory -Path $build }
    $offline = @()
    if ($MavenOffline) { $offline += '-o' }
    $mainArgs = $offline + @("-Dvoucherflow.build.directory=$BuildDirectory", '-DskipTests', 'package')
    if ((Invoke-ProjectMaven -MavenArguments $mainArgs) -ne 0) { throw '主应用构建失败' }
    $supplierBuild = Join-Path $work 'supplier-build'
    $supplierArgs = $offline + @('-f', 'supplier-simulator/pom.xml',
        "-Dvoucherflow.build.directory=$supplierBuild", '-DskipTests', 'package')
    if ((Invoke-ProjectMaven -MavenArguments $supplierArgs) -ne 0) { throw '供应商模拟器构建失败' }

    $jar = Join-Path $build 'voucherflow.jar'
    $deploymentJarSha256 = (Get-FileHash -LiteralPath $jar -Algorithm SHA256).Hash
    New-DeploymentImage $tag $root $jar (Join-Path $work 'main')
    New-DeploymentImage "$tag-supplier" (Join-Path $root 'supplier-simulator') `
        (Join-Path $supplierBuild 'supplier-simulator.jar') (Join-Path $work 'supplier')
    Write-Host "部署镜像 $tag 主应用 SHA256 $deploymentJarSha256"

    $candidate = @{
        Cases = 'adaptive-3x250'; Scenarios = @('mixed'); BurstRate = 600
        SqlInbox = $true; UnitPool = $true; InboxBatchLookup = $true
        InboxCapacity = 512; InboxAdmissionBatchWindowMs = 5; InboxAdmissionBatchSize = 32
        WorkerConnections = 24; ApiConnections = 10; HotApiConnections = 6
        HotApiProcessors = 6; WorkerProcessors = 4; WorkerReceiveBatchSize = 24
        ConsumerThreads = 4; Buckets = 16; BucketGroups = $true; WorkerBatchSize = 32
        WriteIsolation = $true; StatusCache = $true; SingleLedger = $true; DirectWaitMs = 5
        DirectBurstWaitMs = $DirectBurstWaitMs
        Inflight = 4096; FeedbackMode = 'enforce'; FeedbackMaxRate = 1100
        ServiceRate = 500; QueueBudgetSeconds = 7; QueuedRate = 1300; QueuedBurst = 1300
        InitialPollBackoff = $true; DockerPeers = $true; SeparateStoreApi = $true
        DockerStoreApi = $true; HotApiVirtualThreads = $true; IncludeVoucher = $true
        WarmupCount = 200; WarmupRate = 600; WarmupResults = $true
        WorkerDiagnostics = $true; IngressDiagnostics = $true; IngressOutput = 'Quiet'
        IntegratedClaimFlow = $true; WaitForResult = $true; ResultVoucherBatchSize = 32
        IssueValues = $true; MysqlGroupCommit = $true; MysqlWriteHeadroom = $true
    }
    $profile = switch ($Window) {
        'Both' { @{ Rounds = 3; Both600Windows = $true; RequireMilestone = $true } }
        'Worker' { @{ Rounds = 1; WorkerCapacity = $true } }
        { $_ -in @('Sustained','Wakeup') } { @{ Rounds = 1; BurstSeconds = 60; MixedSeconds = 100 } }
        default { @{ Rounds = 1; BurstSeconds = 10; MixedSeconds = 60 } }
    }
    if ($Window -eq 'Worker') { $candidate.InboxCapacity = $WorkerSlots }
    if ($StoreProbe) { $candidate.StoreProbe = $true }
    if ($BatchTrace) {
        $candidate.IngressOutput = 'Batch'
        $candidate.IssueStages = $true
    }
    if ($StoreLockControl) { $candidate.StoreLockControl = $true }
    if ($Window -eq 'Legacy') {
        $profile.LegacyCheck = $true
        $candidate.IntegratedClaimFlow = $false
        $candidate.IssueValues = $false
        $candidate.InboxAdmissionBatchSize = 16
        $candidate.ServiceRate = 80
        $candidate.QueueBudgetSeconds = 40
    }
    # 对照复用同一组镜像，每次只取新部署的第一轮，避免复用已预热的实例。
    $delays = if ($Window -eq 'Wakeup') { 24,16,16,24 } else { 24 }
    if ($Window -eq 'SqlCapacity') {
        $rates = @(-1)
        if ($capacityGateway) {
            $rates = switch ($ConnectionPlan) { 'reuse' { 0 } 'fixed' { 30 } 'both' { 0,30 } }
            $candidate.RoutingEntry = 'gateway'
            $candidate.GatewayClient = $GatewayClient
            $candidate.GatewayPath = $GatewayPath
            $candidate.GatewayEngine = $GatewayEngine
            $candidate.ResultApiConnections = 2
            $candidate.WorkerTier1 = $WorkerTier1.IsPresent
            $candidate.ApiTier1 = $ApiTier1.IsPresent
            $gatewayId = docker image inspect --format '{{.Id}}' public.ecr.aws/docker/library/nginx:1.28.0-alpine
            if ($LASTEXITCODE -or !$gatewayId) { throw '未找到 Nginx 对照镜像' }
            $files = @{
                gatewayScriptSha256 = 'deploy/gateway/nginx-bench.conf'
                gatewayClientScriptSha256 = 'scripts/p0/socket-peer.mjs'
                lookupSha256 = 'deploy/gateway/lookup-recovery.inc'
                resultOverlaySha256 = 'deploy/bench/compose.claim-result-bench.yaml'
            }
            if ($ApiTier1) { $files.apiTierOverlaySha256 = 'deploy/bench/compose.claim-api-tier1-bench.yaml' }
        }
        $checks = @('multi:observe', 'multi:enforce', 'soldout:enforce')
        if ($SqlAdmission) { $checks = @("multi:$SqlAdmission", "soldout:$SqlAdmission") }
        $issues = @()
        $policies = if ($SqlFeedbackPolicy -eq 'both') { 'legacy','balanced' }
                    elseif ($SqlFeedbackPolicy) { $SqlFeedbackPolicy } else { 'legacy' }
        foreach ($policy in $policies) {
            foreach ($check in $checks) {
                $scenario, $mode = $check.Split(':')
                if ($CapacityCase -ne 'all' -and $scenario -ne $CapacityCase) { continue }
                foreach ($rate in $rates) {
                    $candidate.NewClaimsPerSecond = $rate
                    Write-Host "SqlCapacity $scenario $mode $policy new/s=$rate"
                    $runs = @(& (Join-Path $PSScriptRoot 'measure-queue-capacity.ps1') @candidate @profile `
                        -BuildDirectory $BuildDirectory -MavenOffline:$MavenOffline -DeploymentImage $tag `
                        -SqlCapacityCase $scenario -SqlAdmission $mode -SqlFeedbackPolicy $policy)
                    $run = $runs[-1]
                    $row = Get-Content -LiteralPath (Join-Path $root $run $candidate.Cases 'result.json') -Raw -Encoding utf8 | ConvertFrom-Json
                    $deployed = $row.environment.deployment
                    if ($deployed.imageId -ne $images[$tag] -or $deployed.supplierImageId -ne $images["$tag-supplier"] -or
                            $row.workerJarSha256 -ne $deploymentJarSha256 -or !$row.consistent -or
                            $row.scenario -ne $scenario -or $row.mode -ne $mode -or $row.environment.sqlFeedbackPolicy -ne $policy) {
                        throw "SqlCapacity $check 制品、参数或账实异常，停止对照"
                    }
                    if ($capacityGateway) {
                        if ($deployed.gatewayImageId -ne $gatewayId -or $deployed.resultImageId -ne $images[$tag] -or
                                $row.environment.gatewayPath -ne $GatewayPath -or !$row.compilationScope.verified -or
                                $row.environment.apiTier1 -ne $ApiTier1.IsPresent -or
                                $row.gateway.freshPerSecond -ne $rate -or $row.gateway.runtime -ne '22.14.0') {
                            throw 'P4 网关、结果服务或客户端参数不符'
                        }
                        foreach ($hash in $files.Keys) {
                            if ($deployed.$hash -ne (Get-FileHash -LiteralPath (Join-Path $root $files[$hash])).Hash) {
                                throw "P4 制品不符 $hash"
                            }
                        }
                        Write-Host "P4 measured=$($row.gateway.measured) verified=$($row.gateway.verified) passed=$($row.passed)"
                    }
                    Write-Output $run
                    if (!$row.passed) { $issues += "$check $policy new/s=$rate $($row.reasons -join ', ')" }
                }
            }
        }
        if ($issues.Count) { throw "容量验收未通过 $($issues -join ' / ')" }
        return
    }
    if ($SqlAdmission) { $candidate.SqlAdmission = $SqlAdmission }
    if ($SqlFeedbackPolicy) { $candidate.SqlFeedbackPolicy = $SqlFeedbackPolicy }
    if ($unified) {
        $candidate.WorkerTier1 = $WorkerTier1.IsPresent
        $candidate.ApiTier1 = $ApiTier1.IsPresent
        $candidate.MysqlLogSamples = $MysqlLogSamples.IsPresent
        $candidate.MysqlGroupNoDelayCount = $MysqlGroupNoDelayCount
        $candidate.InboxWakeupRows = $InboxWakeupRows
        . (Join-Path $PSScriptRoot 'bench/unified-claim.ps1')
        Invoke-UnifiedClaimSeries -Common $candidate -Compare:($Window -eq 'UnifiedCompare') `
            -Engine $GatewayEngine -Split:$SeparateResultApi -Policy $SqlFeedbackPolicy -Fresh:($ConnectionPlan -eq 'fixed') `
            -Image $tag -ExpectedImages $images -JarHash $deploymentJarSha256 -Build $BuildDirectory -Offline:$MavenOffline
        return
    }
    if ($Window -eq 'Routing') {
        $entries = if ($Entry) { @($Entry) } else { @('single','split','gateway') }
        if ($GatewayPath) {
            $entries = switch ($GatewayPath) {
                'both' { 'host','bridge' }
                'abba' { 'host','bridge','bridge','host' }
                default { $GatewayPath }
            }
            $candidate.GatewayClient = $GatewayClient.ToLowerInvariant()
        }
        if ($GatewayClient -eq 'node') {
            $clientScript = Join-Path $root 'scripts/p0/socket-peer.mjs'
            $clientHash = (Get-FileHash -LiteralPath $clientScript).Hash
        }
        $candidate.GatewayEngine = $GatewayEngine
        if ($SeparateResultApi) {
            . (Join-Path $PSScriptRoot 'bench/queue-capacity-milestone.ps1')
            $candidate.ResultApiConnections = 2
            $expectedWorkerTier = if ($WorkerTier1) { 1 } else { 4 }
        }
        if ($WorkerTier1) { $candidate.WorkerTier1 = $true }
        if ($VerifyAcceptance) { $candidate.VerifyAcceptance = $true }
        $gatewayScript = Join-Path $root 'deploy/gateway/server.mjs'
        if ($GatewayEngine -eq 'nginx') {
            $gatewayScript = Join-Path $root 'deploy/gateway/nginx-bench.conf'
            $lookup = if ($SeparateResultApi) { 'lookup-recovery.inc' } else { 'lookup-hot.inc' }
            $lookupHash = (Get-FileHash -LiteralPath (Join-Path $root 'deploy/gateway' $lookup)).Hash
            if ($SeparateResultApi) {
                $overlayHash = (Get-FileHash -LiteralPath (Join-Path $root 'deploy/bench/compose.claim-result-bench.yaml')).Hash
            }
            $nginxImage = docker image inspect --format '{{.Id}}' public.ecr.aws/docker/library/nginx:1.28.0-alpine
            if ($LASTEXITCODE -or !$nginxImage) { throw '未找到 Nginx 对照镜像' }
        }
        $gatewayHash = (Get-FileHash -LiteralPath $gatewayScript).Hash
        $failed = @()
        $newRates = switch ($ConnectionPlan) {
            'reuse' { 0 }
            'fixed' { 30 }
            'both' { 0,30 }
            default { -1 }
        }
        $queries = if ($QuerySlots -eq 'abba') { 96,192,192,96 } else { [int]$QuerySlots }
        $rounds = foreach ($newRate in $newRates) {
            foreach ($slots in $queries) {
                foreach ($pathCase in $entries) {
                    [pscustomobject]@{ Path = $pathCase; NewRate = $newRate; Slots = $slots }
                }
            }
        }
        foreach ($round in $rounds) {
            $entryCase = $round.Path
            $candidate.NewClaimsPerSecond = $round.NewRate
            $candidate.QuerySlots = $round.Slots
            $mode = $entryCase
            if ($GatewayPath) {
                $mode = 'gateway'
                $candidate.GatewayPath = $entryCase
            }
            Write-Host "Routing $mode $entryCase client=$GatewayClient new/s=$($round.NewRate) query=$($round.Slots) 600/s x 10s + store 60s"
            $runs = @(& (Join-Path $PSScriptRoot 'measure-queue-capacity.ps1') @candidate @profile `
                -BuildDirectory $BuildDirectory -MavenOffline:$MavenOffline -DeploymentImage $tag -RoutingEntry $mode `
                -GatewayWorkers $GatewayWorkers -RoutingClaimConnections $RoutingClaimConnections)
            Write-Output $runs
            $path = Join-Path $root $runs[-1] $candidate.Cases 'result.json'
            $row = @(Get-Content -LiteralPath $path -Raw -Encoding UTF8 | ConvertFrom-Json)[0]
            if ($row.environment.deployment.imageId -ne $images[$tag] -or
                    ($SeparateResultApi -and ($row.environment.resultApiGeneralConnections -ne 2 -or
                        !$row.compilationScope.verified -or $row.compilationScope.peers.PSObject.Properties.Name.Count -ne 6 -or
                        $row.compilationScope.peers.'queued-worker-1.log'.tieredStopAtLevel -ne $expectedWorkerTier -or
                        $row.environment.deployment.resultOverlaySha256 -ne $overlayHash -or
                        $row.environment.hotApiGeneralConnections -ne 4 -or
                        $row.environment.deployment.resultImageId -ne $images[$tag] -or
                        $row.gatewayExercise.isolatedRead -ne 200 -or $row.routing.resultRoleMismatch -ne 0)) -or
                    $row.environment.deployment.supplierImageId -ne $images["$tag-supplier"] -or
                    $row.environment.deployment.gatewayScriptSha256 -ne $gatewayHash -or
                    (Get-FileHash -LiteralPath $gatewayScript).Hash -ne $gatewayHash -or
                    $row.environment.gatewayEngine -ne $GatewayEngine -or
                    ($GatewayEngine -eq 'nginx' -and ($row.environment.deployment.gatewayImageId -ne $nginxImage -or
                            $row.environment.deployment.lookupSha256 -ne $lookupHash)) -or
                    ($GatewayPath -and ($row.environment.gatewayPath -ne $entryCase -or
                        $row.environment.gatewayClient -ne $GatewayClient)) -or
                    ($GatewayClient -eq 'node' -and ($row.environment.deployment.gatewayClientScriptSha256 -ne $clientHash -or
                        (Get-FileHash -LiteralPath $clientScript).Hash -ne $clientHash)) -or
                    $row.environment.maxParallelHotResultRequests -ne $round.Slots -or
                    $row.routing.entry -ne $mode -or !$row.consistent -or !$row.localIssueAudit.complete -or
                    $row.applicationAudit.integrityAlerts -ne 0 -or $row.missingAccepted -or
                    $row.missingOrMismatchedHotFacts -or $row.missingOrMismatchedBusinessFacts) {
                throw "Routing $mode 制品或核账异常，停止对照"
            }
            if ($round.NewRate -ge 0) {
                $check = node (Join-Path $root 'scripts/p0/routing-report.mjs') (Join-Path $root $runs[-1]) | ConvertFrom-Json
                if ($LASTEXITCODE -or $row.connectionPlan.freshPerSecond -ne $round.NewRate -or
                        !$check.runs[0].claim.plan.verified) {
                    throw "Routing $entryCase 新建连接与计划不符，停止对照"
                }
                Write-Host "Routing verified fresh=$($check.runs[0].claim.fresh.requests) reused=$($check.runs[0].claim.reused.requests)"
            }
            $storeOk = $row.flows.direct.valid + $row.flows.read.valid + $row.flows.redeem.valid + $row.flows.supplier.valid
            if ($VerifyAcceptance) {
                $p3 = $row.acceptanceExercise
                if (!$p3.verified -or $p3.restarts -ne 2 -or $p3.committed.orders -ne 2 -or
                        $p3.committed.vouchers -ne 2 -or $p3.committed.occupied -ne 0) {
                    throw 'P3 故障演练证据缺失或核账异常，停止对照'
                }
                Write-Host "P3 verified replay=$($p3.replay202) reset=$($p3.resetAfter202) cache=$($p3.cacheRefills) restarts=$($p3.restarts)"
                if ($row.hotDelivery.planToReceipt.p95Ms -gt 150) { $failed += "P3-receipt-$entryCase-$($round.NewRate)" }
            }
            if ($SeparateResultApi) {
                $reads = $row.resultReads
                $issues = @(Get-Queue600ProfileFailures -Result $row -BurstSeconds 10 -WarmupResults)
                $issues += @(Get-QueueMilestoneFailures -Result $row -BurstRate 600 -BurstSeconds 10 -MixedSeconds 60 -UnitPool -ResultProtocol 'wait-with-voucher')
                if ($issues.Count) { $failed += "SQL-$entryCase-$($round.NewRate) $($issues -join ', ')" }
                $ready = $reads.alreadyCommittedAtFirstGet
                Write-Host "Routing P2 ready=$($ready.samples) mixedP95=$($ready.p95Ms) probeP95=$($reads.readyProbe.planToDetail.p95Ms) recovery=$($reads.receiptProbe.verified)"
                if ($reads.readyProbe.verified -ne 600 -or $reads.readyProbe.planToDetail.p95Ms -gt 100 -or
                        $ready.samples -lt 1 -or $ready.p95Ms -gt 100 -or $reads.receiptProbe.verified -ne 120 -or
                        $reads.commitToDetailUpper.samples -ne 6000 -or $row.routing.counts.'result.hot' -lt 6000 -or
                        $row.waitMetrics.saturation -or $row.waitMetrics.timeouts -or $row.waitMetrics.detailTimeout -or
                        $reads.timeout -or $reads.overflow -or $reads.unavailable) { $failed += "P2-$entryCase-$($round.NewRate)" }
            }
            if ($row.routing.misrouted -ne 0 -or $row.routing.missingId -ne 0 -or $row.routing.duplicateId -ne 0 -or
                    $storeOk -ne 3720 -or $row.flows.redeem.successfulP95Ms -gt 300 -or
                    ($mode -eq 'gateway' -and ($row.gatewayExercise.redemptions -ne 50 -or
                    $row.gatewayExercise.redeemP95Ms -gt 300 -or $row.gatewayExercise.recoveryReads -ne 2 -or
                    $row.gatewayExercise.blockedPost -ne 503))) { $failed += $entryCase }
            Write-Host "Routing $mode issued=$($row.issued), store=$storeOk, routing=$($row.routing | ConvertTo-Json -Compress)"
        }
        if ($failed.Count) { throw "入口、取券、门店或故障恢复检查未通过 $($failed -join ', ')" }
        return
    }
    $index = 0
    foreach ($delay in $delays) {
        $index++
        if ($Window -eq 'Wakeup') { Write-Host "ABBA $index wakeup=$delay ms" }
        $runs = @(& (Join-Path $PSScriptRoot 'measure-queue-capacity.ps1') @candidate @profile `
            -BuildDirectory $BuildDirectory -MavenOffline:$MavenOffline -DeploymentImage $tag -InboxWakeupMs $delay)
        Write-Output $runs
        if ((Get-FileHash -LiteralPath $jar -Algorithm SHA256).Hash -ne $deploymentJarSha256) {
            throw '压测二次构建的主应用与部署镜像中的 JAR 不一致'
        }
        if ($Window -ne 'Wakeup') { continue }
        $path = Join-Path $root $runs[-1] $candidate.Cases 'result.json'
        $row = @(Get-Content -LiteralPath $path -Raw -Encoding UTF8 | ConvertFrom-Json)[0]
        if ($row.environment.deployment.imageId -ne $images[$tag] -or
                $row.environment.deployment.supplierImageId -ne $images["$tag-supplier"]) {
            throw "第 $index 轮部署镜像发生变化"
        }
        if (!$row.consistent -or !$row.localIssueAudit.complete -or $row.applicationAudit.integrityAlerts -ne 0 -or
                $row.missingAccepted -or $row.missingOrMismatchedHotFacts -or $row.missingOrMismatchedBusinessFacts) {
            throw "第 $index 轮业务核账异常，停止对照"
        }
        Write-Host "ABBA $index verified issued=$($row.issued) middle=$($row.sustainedInterval.committed)"
    }
} finally {
    foreach ($name in $images.Keys) {
        $current = docker image inspect --format '{{.Id}}' $name
        if ($LASTEXITCODE -ne 0 -or $current -ne $images[$name]) {
            Write-Warning "镜像标签已变化或无法确认，保留 $name"
            continue
        }
        docker image rm $name | Out-Host
        if ($LASTEXITCODE -ne 0) { Write-Warning "未能移除本次镜像 $name" }
    }
    foreach ($directory in $created) {
        $current = Get-Item -LiteralPath $directory.FullName -Force
        if ($current.Parent.FullName -ne $temporary -or $current.FullName -notin @($work, $build) -or
                ($current.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
            throw "临时目录已变化，保留 $($directory.FullName)"
        }
        Remove-Item -LiteralPath $current.FullName -Recurse -Force
    }
}
