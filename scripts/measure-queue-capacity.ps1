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
    [switch]$HotApiAtomicSessionTouch,
    [switch]$SaveSessionOnResponse,
    [switch]$HotApiIsolatedSessionRedis,
    [switch]$HotApiTier1,
    [ValidateRange(0,64)][int]$HotApiProcessors = 0,
    [ValidateRange(0,64)][int]$WorkerProcessors = 0,
    [switch]$DockerPeers,
    [switch]$DockerStoreApi,
    [ValidatePattern('^vf-claim-check:[a-f0-9]{32}$')][string]$DeploymentImage,
    [switch]$LegacyCheck,
    [ValidateSet('single','split','gateway')][string]$RoutingEntry,
    [ValidateRange(1,8)][int]$GatewayWorkers = 1,
    [ValidateRange(0,4096)][int]$RoutingClaimConnections = 0,
    [ValidateSet('host','bridge','native')][string]$GatewayPath,
    [ValidateSet('legacy','balanced')][string]$SqlFeedbackPolicy = 'legacy',
    [ValidateSet('multi','soldout')][string]$SqlCapacityCase,
    [ValidateSet('off','observe','enforce')][string]$SqlAdmission = 'observe',
    [switch]$WorkerCapacity,
    [switch]$MysqlWriteHeadroom,
    [switch]$MysqlGroupCommit,
    [ValidateRange(0,100000)][int]$MysqlGroupNoDelayCount = 0,
    [switch]$IssueStages,
    [switch]$IssueValues,
    [string]$MysqlStorageRoot,
    [ValidateRange(1,32)][int]$WorkerConnections = 6,
    [ValidateSet('burst','mixed','soldout','overload')][string[]]$Scenarios = @('mixed'),
    [ValidateRange(1,2000)][int]$BurstRate = 200,
    [ValidateRange(1,120)][int]$BurstSeconds = 10,
    [ValidateRange(1,180)][int]$MixedSeconds = 60,
    [ValidateRange(1,8192)][int]$Inflight = 256,
    [ValidateRange(1,32)][int]$Buckets = 8,
    [ValidateRange(0,2000)][int]$WarmupCount = 200,
    [ValidateRange(1,1000)][int]$WarmupRate = 40,
    [switch]$WarmupResults,
    [switch]$WarmupOverlap,
    [ValidateRange(1,32)][int]$ConsumerThreads = 4,
    [ValidateRange(1,32)][int]$WorkerReceiveBatchSize = 8,
    [ValidateRange(1,32)][int]$WorkerBatchSize = 1,
    [switch]$BucketGroups,
    [switch]$WriteIsolation,
    [ValidateRange(0,10)][int]$DirectWaitMs = 0,
    [ValidateRange(0,500)][int]$DirectBurstWaitMs = 0,
    [switch]$StatusCache,
    [switch]$WaitForResult,
    [switch]$IncludeVoucher,
    [ValidateRange(1,32)][int]$ResultVoucherBatchSize = 1,
    [switch]$SingleLedger,
    [switch]$UnitPool,
    [switch]$SqlInbox,
    [switch]$IntegratedClaimFlow,
    [switch]$InboxBatchLookup,
    [ValidateRange(1,8192)][int]$InboxCapacity = 512,
    [ValidateRange(1,32)][int]$InboxAdmissionBatchSize = 16,
    [ValidateRange(0,5)][int]$InboxAdmissionBatchWindowMs = 5,
    [ValidateSet('fixed','observe','enforce')][string]$FeedbackMode = 'observe',
    [ValidateRange(4,10000)][int]$FeedbackMaxRate = 320,
    [ValidateRange(1,10000)][int]$ServiceRate = 80,
    [ValidateRange(1,120)][int]$QueueBudgetSeconds = 40,
    [ValidateRange(1,10000)][int]$QueuedRate = 1000,
    [ValidateRange(1,10000)][int]$QueuedBurst = 1000,
    [switch]$LockSamples,
    [switch]$SessionSamples,
    [switch]$StoreProbe,
    [switch]$MysqlLogSamples,
    [switch]$StoreLockControl,
    [switch]$RequireMilestone,
    [switch]$Both600Windows,
    [switch]$IngressDiagnostics,
    [ValidateSet('Sync','Quiet','Batch')][string]$IngressOutput = 'Sync',
    [switch]$WorkerDiagnostics,
    [switch]$ConnectionAttribution,
    [switch]$InitialPollBackoff,
    [switch]$MavenOffline,
    [ValidatePattern('^\.local/(?:[A-Za-z0-9_-]+/)*[A-Za-z0-9_-]+$')]
    [string]$BuildDirectory,
    [ValidateSet(16,24)][int]$InboxWakeupMs = 24,
    [ValidateRange(0,512)][int]$InboxWakeupRows = 0,
    [ValidateSet('java','node')][string]$GatewayClient = 'java',
    [ValidateSet(-1,0,30)][int]$NewClaimsPerSecond = -1,
    [ValidateSet(96,192)][int]$QuerySlots = 96,
    [ValidateSet('node','nginx')][string]$GatewayEngine = 'node',
    [switch]$VerifyAcceptance,
    [switch]$WorkerTier1,
    [switch]$ApiTier1,
    [ref]$RunDirectory
)
$ErrorActionPreference = 'Stop'
if ($VerifyAcceptance -and (!$DeploymentImage -or !$ResultApiConnections -or $GatewayEngine -ne 'nginx')) {
    throw '受理故障验证需要隔离的 Nginx 和独立结果服务'
}
if ($ApiTier1 -and (!$DeploymentImage -or !$ResultApiConnections -or $RoutingEntry -ne 'gateway' -or $HotApiTier1)) {
    throw 'API 一级编译对照需要部署镜像、统一网关和独立结果服务'
}
if ($WorkerTier1 -and (!$DeploymentImage -or !$ResultApiConnections -or $HotApiTier1)) {
    throw 'Worker 编译对照需要独立结果部署'
}
if ($GatewayEngine -eq 'nginx' -and ($RoutingEntry -ne 'gateway' -or $GatewayWorkers -ne 1 -or
        $GatewayPath -notin 'host','bridge')) { throw 'Nginx 对照需要单进程 gateway 和 host 或 bridge 路径' }
if ($LegacyCheck -and !$DeploymentImage) { throw '回退验证需要实际部署镜像' }
if ($GatewayPath -and $RoutingEntry -ne 'gateway') { throw 'GatewayPath 只用于 gateway 入口对照' }
if ($GatewayClient -eq 'node' -and !$GatewayPath) { throw 'GatewayClient node 需要 -RoutingEntry gateway 并指定 -GatewayPath' }
if ($NewClaimsPerSecond -ge 0 -and ($GatewayClient -ne 'node' -or $GatewayPath -notin 'host','bridge')) {
    throw '固定新连接需要 Node 客户端及 host 或 bridge 网关路径'
}
if ($QuerySlots -ne 96 -and $RoutingEntry -ne 'single') { throw '192 查询名额仅用于普通单入口诊断' }
if ($SqlCapacityCase -and (!$DeploymentImage -or !$SqlInbox -or !$SeparateStoreApi -or $LegacyCheck -or
        ($RoutingEntry -and ($GatewayEngine -ne 'nginx' -or !$ResultApiConnections -or $NewClaimsPerSecond -lt 0)) -or
        $RequireMilestone -or $WorkerCapacity -or $Rounds -ne 1)) {
    throw 'SQL 容量验证需要隔离的双入口或独立结果服务与固定连接网关'
}
if ($RoutingEntry -and (!$DeploymentImage -or $LegacyCheck -or $RequireMilestone -or $WorkerCapacity -or $Rounds -ne 1)) {
    throw '入口对照仅支持单轮独立部署诊断'
}
if ($WorkerCapacity -and (!$DeploymentImage -or $LegacyCheck -or $RequireMilestone -or $Rounds -ne 1)) {
    throw 'Worker 消费实验只支持单独的部署轮次。使用 measure-deployment.ps1 -Window Worker'
}
if ($MysqlStorageRoot) {
    $storageParent = Get-Item -LiteralPath $MysqlStorageRoot -Force
    if ($storageParent.PSProvider.Name -ne 'FileSystem' -or !$storageParent.PSIsContainer) {
        throw 'MysqlStorageRoot 必须指向已存在的本地目录'
    }
    for ($ancestor = $storageParent; $ancestor; $ancestor = $ancestor.Parent) {
        if ($ancestor.Attributes -band [IO.FileAttributes]::ReparsePoint) {
            throw '临时库目录不可经过链接或重解析点'
        }
    }
}
if ($DockerStoreApi -and (-not $DockerPeers -or -not $SeparateStoreApi -or -not $SqlInbox)) {
    throw '-DockerStoreApi 需要 SQL 受理、独立门店和 DockerPeers'
}
if ($IntegratedClaimFlow -and (-not $SqlInbox -or -not $SeparateStoreApi -or -not $StatusCache -or
        -not $WriteIsolation -or -not $IncludeVoucher -or -not $WaitForResult)) {
    throw '联合候选需要 SQL 受理、独立门店、写隔离、终态缓存、有界等待和合并券详情'
}
if ($InboxAdmissionBatchSize -gt 16 -and -not $IntegratedClaimFlow) {
    throw '受理第 17 至 32 笔仅用于联合候选的积压批次'
}
if ($WarmupCount -eq 0 -and ($WarmupResults -or $WarmupOverlap)) {
    throw '-WarmupCount 0 不能启用 -WarmupResults 或 -WarmupOverlap'
}
if ($WarmupOverlap -and (-not $WarmupResults -or $WarmupCount -lt 2)) {
    throw '-WarmupOverlap 需要启用 -WarmupResults，且预热至少 2 笔'
}
$diagnosticWarmup = $WarmupCount -eq 0 -or $WarmupOverlap -or ($BurstRate -eq 600 -and $WarmupCount -ne 200)
if ($RequireMilestone -and ($WarmupCount -eq 0 -or $WarmupOverlap)) {
    throw '零预热和重叠预热仅用于诊断，不能启用 -RequireMilestone'
}
if ($RequireMilestone -and $BurstRate -eq 600 -and $WarmupCount -ne 200) {
    throw '600/s 验收须常规预热 200 笔'
}
if (($DirectWaitMs -gt 0 -or $DirectBurstWaitMs -gt 0) -and -not $WriteIsolation) {
    throw '门店直领等待需要启用 -WriteIsolation'
}
if ($DockerPeers -and $HotApiConnections -eq 0) {
    throw 'DockerPeers 需要独立热门入口，设置 -HotApiConnections'
}
if ($HotApiConnections -eq 0 -and ($HotApiVirtualThreads -or $HotApiAtomicSessionTouch -or $HotApiProcessors -gt 0)) {
    throw '热门 API 参数需要独立进程，设置 -HotApiConnections'
}
if ($ResultApiConnections -gt 0 -and $ResultApiConnections -ge $HotApiConnections) {
    throw '-ResultApiConnections 从 -HotApiConnections 中划拨，须为热门领取入口保留至少一个连接'
}
if ($DeploymentImage -and $ResultApiConnections -and ($GatewayEngine -ne 'nginx' -or
        $ResultApiConnections -ne 2 -or $HotApiConnections -ne 6)) {
    throw '部署对照仅支持 Nginx 和申请 4 条、结果 2 条主库连接'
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
if ($InboxBatchLookup -and (-not $SqlInbox -or $HotApiConnections -eq 0)) {
    throw '-InboxBatchLookup 需要启用 -SqlInbox 并通过 -HotApiConnections 启动独立热门入口'
}
if ($SaveSessionOnResponse -and (-not $SqlInbox -or $HotApiConnections -eq 0)) {
    throw '-SaveSessionOnResponse 仅用于有独立热门入口的 -SqlInbox 对照'
}
if ($HotApiIsolatedSessionRedis -and (-not $SqlInbox -or -not $IngressDiagnostics -or $HotApiConnections -eq 0)) {
    throw '-HotApiIsolatedSessionRedis 仅用于独立热门入口的 -SqlInbox -IngressDiagnostics 压测'
}
if ($HotApiTier1 -and (-not $SqlInbox -or -not $IngressDiagnostics -or $HotApiConnections -eq 0)) {
    throw '-HotApiTier1 仅用于独立热门入口的 -SqlInbox -IngressDiagnostics 压测'
}
if ($IngressOutput -ne 'Sync' -and (-not $SqlInbox -or -not $IngressDiagnostics -or $HotApiConnections -eq 0)) {
    throw '-IngressOutput Quiet 或 Batch 需要独立热门入口及 -SqlInbox -IngressDiagnostics'
}
if ($IngressOutput -eq 'Quiet' -and ($HotApiAtomicSessionTouch -or $SessionSamples)) {
    throw '-IngressOutput Quiet 不采集原子续期或 MySQL 会话匹配所需的逐笔记录'
}
if ($StoreLockControl -and (!$StoreProbe -or $BurstSeconds -ne 10 -or $MixedSeconds -ne 60 -or
        $Rounds -ne 1 -or ($Scenarios -join ',') -ne 'mixed')) {
    throw '锁等待对照需要 -StoreProbe 且仅支持单轮混合突发'
}
if ($MysqlGroupNoDelayCount -and !$MysqlGroupCommit) { throw '-MysqlGroupNoDelayCount 需要 -MysqlGroupCommit' }
if ($MysqlLogSamples -and (!$DeploymentImage -or !$DockerPeers -or !$SqlInbox -or !$IngressDiagnostics -or
        $SessionSamples -or $LockSamples -or $StoreProbe)) {
    throw '-MysqlLogSamples 仅用于隔离部署，不能与其他 MySQL 采样同时使用'
}
if ($StoreProbe -and (!$DeploymentImage -or !$DockerStoreApi -or !$SqlInbox -or !$IngressDiagnostics -or
        $SessionSamples -or $LockSamples -or $WorkerCapacity -or $RequireMilestone)) {
    throw '-StoreProbe 仅用于单独部署的门店诊断，不能与验收或其他 MySQL 采样同时使用'
}
if ($SessionSamples -and ($LockSamples -or -not $DockerPeers -or -not $SqlInbox -or -not ($IngressDiagnostics -or $WorkerDiagnostics))) {
    throw '-SessionSamples 需要 -DockerPeers -SqlInbox 和入口或 Worker 诊断，不能与 -LockSamples 同时启用'
}
if ($Both600Windows -and (-not $RequireMilestone -or $BurstRate -ne 600 -or $Rounds -lt 3 -or
        $Scenarios.Count -ne 1 -or $Scenarios[0] -ne 'mixed' -or $FeedbackMode -ne 'enforce' -or
        $PSBoundParameters.ContainsKey('BurstSeconds') -or $PSBoundParameters.ContainsKey('MixedSeconds'))) {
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
if ($PSBoundParameters.ContainsKey('RunDirectory')) { $RunDirectory.Value = $run }
$projectRoot = Split-Path -Parent $PSScriptRoot
$failed = @()
$formal600 = $RequireMilestone -and $BurstRate -eq 600
# 预热只在启动时执行一次。诊断多轮时独立启动，避免后续轮复用已经热起来的服务。
$starts = if ($formal600 -or $diagnosticWarmup) { $Rounds } else { 1 }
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
if ($DeploymentImage -and $deploymentJarSha256 -and
        (Get-FileHash -LiteralPath (Join-Path $projectRoot $workerJar)).Hash -ne $deploymentJarSha256) {
    throw '部署镜像与压测应用哈希不同'
}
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
        "-Dvf.load.ingressOutput=$($IngressOutput.ToUpperInvariant())",
        "-Dvf.load.workerDiagnostics=$(($WorkerDiagnostics.IsPresent -or $ConnectionAttribution.IsPresent).ToString().ToLowerInvariant())",
        "-Dvf.load.connectionAttribution=$($ConnectionAttribution.IsPresent.ToString().ToLowerInvariant())",
        "-Dvoucherflow.messaging.initial-poll-backoff=$($InitialPollBackoff.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.warmupCount=$WarmupCount", "-Dvf.load.warmupRate=$WarmupRate",
        "-Dvf.load.warmupResults=$($WarmupResults.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.warmupOverlap=$($WarmupOverlap.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.burstRate=$BurstRate",
        "-Dvf.load.inflight=$Inflight", "-Dvf.load.buckets=$Buckets",
        "-Dvf.load.workerJar=$workerJar", "-Dvf.load.workers=$workers",
        "-Dvf.load.workerBatchSize=$WorkerBatchSize",
        "-Dvoucherflow.messaging.worker-receive-batch-size=$WorkerReceiveBatchSize",
        "-Dvoucherflow.messaging.consumer-threads=$ConsumerThreads",
        "-Dvf.load.bucketGroups=$($BucketGroups.IsPresent)", "-Dvf.load.singleLedger=$($SingleLedger.IsPresent)",
        "-Dvf.load.unitPool=$($UnitPool.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.sqlInbox=$($SqlInbox.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.integratedClaimFlow=$($IntegratedClaimFlow.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.issueStages=$($IssueStages.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.issueValues=$($IssueValues.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.inboxBatchLookup=$($InboxBatchLookup.IsPresent.ToString().ToLowerInvariant())",
        "-Dvoucherflow.messaging.inbox-capacity-per-campaign=$InboxCapacity",
        "-Dvoucherflow.messaging.inbox-admission-batch-size=$InboxAdmissionBatchSize",
        "-Dvoucherflow.messaging.inbox-admission-batch-window-ms=$InboxAdmissionBatchWindowMs",
        "-Dvoucherflow.messaging.inbox-wakeup-coalesce-ms=$InboxWakeupMs",
        "-Dvoucherflow.messaging.inbox-wakeup-rows=$InboxWakeupRows",
        "-Dvf.load.hotApiPoolSize=$HotApiConnections",
        "-Dvf.load.resultApiConnections=$ResultApiConnections",
        "-Dvf.load.hotApiVirtualThreads=$($HotApiVirtualThreads.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.hotApiAtomicSessionTouch=$($HotApiAtomicSessionTouch.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.saveSessionOnResponse=$(($SaveSessionOnResponse -or $HotApiAtomicSessionTouch).ToString().ToLowerInvariant())",
        "-Dvf.load.hotApiIsolatedSessionRedis=$($HotApiIsolatedSessionRedis.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.hotApiTier1=$($HotApiTier1.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.hotApiProcessors=$HotApiProcessors",
        "-Dvf.load.workerProcessors=$WorkerProcessors",
        "-Dvf.load.dockerPeers=$($DockerPeers.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.dockerStoreApi=$($DockerStoreApi.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.deploymentImage=$DeploymentImage",
        "-Dvf.load.legacyCheck=$($LegacyCheck.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.routingEntry=$RoutingEntry",
        "-Dvf.load.gatewayWorkers=$GatewayWorkers",
        "-Dvf.load.routingClaimConnections=$RoutingClaimConnections",
        "-Dvf.load.gatewayPath=$GatewayPath",
        "-Dvf.load.gatewayClient=$($GatewayClient.ToLowerInvariant())",
        "-Dvf.load.gatewayEngine=$($GatewayEngine.ToLowerInvariant())",
        "-Dvf.load.workerTier1=$($WorkerTier1.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.apiTier1=$($ApiTier1.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.verifyAcceptance=$($VerifyAcceptance.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.newClaimsPerSecond=$NewClaimsPerSecond",
        "-Dvf.load.querySlots=$QuerySlots",
        "-Dvf.load.sqlFeedbackPolicy=$SqlFeedbackPolicy",
        "-Dvf.load.sqlCapacityCase=$SqlCapacityCase",
        "-Dvf.load.sqlAdmission=$SqlAdmission",
        "-Dvf.load.workerCapacity=$($WorkerCapacity.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.mysqlWriteHeadroom=$($MysqlWriteHeadroom.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.mysqlGroupCommit=$($MysqlGroupCommit.IsPresent.ToString().ToLowerInvariant())",
        "-Dvf.load.mysqlGroupNoDelayCount=$MysqlGroupNoDelayCount",
        "-Dvf.load.separateStoreApi=$($SeparateStoreApi.IsPresent.ToString().ToLowerInvariant())",
        "-Dspring.datasource.hikari.maximum-pool-size=$ApiConnections",
        "-Dvoucherflow.write-isolation.enabled=$($WriteIsolation.IsPresent.ToString().ToLowerInvariant())",
        "-Dvoucherflow.write-isolation.direct-wait-ms=$DirectWaitMs",
        "-Dvoucherflow.write-isolation.direct-burst-wait-ms=$DirectBurstWaitMs",
        "-Dvoucherflow.messaging.status-cache-enabled=$($StatusCache.IsPresent.ToString().ToLowerInvariant())",
        "-Dvoucherflow.messaging.feedback.mode=$FeedbackMode", "-Dvf.load.lockSamples=$($LockSamples.IsPresent)",
        "-Dvf.load.sessionSamples=$($SessionSamples.IsPresent)",
        "-Dvf.load.storeProbe=$($StoreProbe.IsPresent)",
        "-Dvf.load.mysqlLogSamples=$($MysqlLogSamples.IsPresent)",
        "-Dvf.load.storeLockControl=$($StoreLockControl.IsPresent)",
        "-Dvoucherflow.messaging.feedback.max-rate=$FeedbackMaxRate", "-Dvoucherflow.messaging.service-rate=$ServiceRate",
        "-Dvoucherflow.messaging.queue-budget=${QueueBudgetSeconds}s",
        "-Dvf.load.queuedRate=$QueuedRate", "-Dvf.load.queuedBurst=$QueuedBurst",
        "-Dvf.load.workerRate=$rate", "-Dvf.load.workerPoolSize=$pool",
        "-Dvoucherflow.messaging.status-poll-optimization=$adaptive"
    )
    if ($IntegratedClaimFlow) { $arguments += '-Djdk.httpclient.keepalive.timeout=90' }
    $results = [System.Collections.Generic.List[object]]::new()
    foreach ($profile in $profiles) {
        $profileRoot = if ($Both600Windows) { "$run/$caseName/hot-$($profile.Hot)s" } else { "$run/$caseName" }
        $windowArgs = @("-Dvf.load.burstSeconds=$($profile.Hot)", "-Dvf.load.mixedSeconds=$($profile.Mixed)")
        for ($start = 1; $start -le $starts; $start++) {
            $directory = if ($formal600 -or $starts -gt 1) { "$profileRoot/start-$start" } else { $profileRoot }
            $output = "$directory/result.json"
            Write-Host "运行 $caseName，报告写入 $output"
            $storageArgs = @()
            $scratch = $null
            if ($MysqlStorageRoot) {
                $leaf = 'VoucherFlow-bench-' + [guid]::NewGuid().ToString('N')
                $target = Join-Path $storageParent.FullName $leaf
                # No -Force. A collision must stop this run without touching the existing contents.
                $scratch = New-Item -Path $target -ItemType Directory -ErrorAction Stop
                $storageArgs += "-Dvf.load.mysqlScratch=$($scratch.FullName)"
                Write-Host "测试库使用独立临时目录 $($scratch.FullName)"
            }
            try {
                $testEnvironment = @{ VF_CLAIM_RESULT_WAIT_ENABLED = $resultWaitEnabled }
                if ($GatewayClient -eq 'node' -and $GatewayPath -eq 'host' -and $env:VF_P0_NODE) {
                    $testEnvironment.VF_P0_NODE = $env:VF_P0_NODE
                }
                $code = Invoke-ProjectMaven -MavenArguments ($arguments + $windowArgs + $storageArgs + @("-Dvf.load.output=$output", 'surefire:test')) `
                    -Environment $testEnvironment
            } finally {
                if ($scratch) {
                    # Delete only this invocation's directory after Testcontainers has released the mount.
                    $live = docker ps --quiet --filter "label=vf.mysql.scratch=$leaf"
                    if ($LASTEXITCODE -ne 0 -or $live) { throw "测试库尚未确认停止，保留 $target" }
                    $current = Get-Item -LiteralPath $target -Force
                    if ($current.FullName -ne $scratch.FullName -or $current.Parent.FullName -ne $storageParent.FullName -or
                            $current.Name -ne $leaf -or $current.CreationTimeUtc -ne $scratch.CreationTimeUtc -or
                            ($current.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
                        throw "临时目录状态异常，保留 $target"
                    }
                    # Docker Desktop may expose the image's mysql.sock symlink as an NTFS file reparse point.
                    # Unlink only that leaf. Never follow it or accept a directory junction.
                    $links = @(Get-ChildItem -LiteralPath $current.FullName -Force -Recurse -Attributes ReparsePoint)
                    if ($links.Count -eq 1 -and !$links[0].PSIsContainer -and
                            $links[0].FullName -eq (Join-Path $current.FullName 'mysql.sock')) {
                        Remove-Item -LiteralPath $links[0].FullName -Force -ErrorAction Stop
                    } elseif ($links.Count) {
                        throw "临时目录有未知链接，保留 $target"
                    }
                    Remove-Item -LiteralPath $current.FullName -Recurse -Force -ErrorAction Stop
                }
            }
            if ($code -ne 0) {
                if ($DeploymentImage -and !(Test-Path -LiteralPath (Join-Path $projectRoot $output))) {
                    throw "部署未生成压测报告，先修复启动或预热错误。日志目录 $directory"
                }
                $failed += "$caseName/$start"
                Write-Warning "压测执行或数据一致性检查失败，见 $output"
            }
            try {
                $report = Get-Content -LiteralPath (Join-Path $projectRoot $output) -Raw | ConvertFrom-Json
                if ($DeploymentImage -and !$report.environment.deployment.imageId) { throw '缺少实际部署镜像证据' }
                if ($SqlCapacityCase) {
                    if ($code -ne 0 -or !$report.environment.flowPeersVerified -or !$report.consistent -or
                            $report.scenario -ne $SqlCapacityCase -or $report.mode -ne $SqlAdmission) {
                        throw 'SQL 容量实验执行、配置或核账异常'
                    }
                    Write-Host "SqlCapacity $SqlCapacityCase $SqlAdmission passed=$($report.passed) $output"
                    Write-Output $run
                    return
                }
                if ($WorkerCapacity) {
                    Write-Host "Worker 消费实验，报告 $output"
                    if ($code -ne 0 -or $report.scenario -ne 'worker-capacity' -or !$report.environment.flowPeersVerified) {
                        throw 'Worker 消费实验执行失败'
                    }
                    Write-Host "供给连续 $($report.supply.continuous)，主库确认下界 $($report.supply.confirmed)，Worker 确认下界 $($report.window.confirmed)，结论 $($report.verdict)"
                    if ($report.verdict -ne 'PASS') { throw "Worker 消费实验未通过，详见 $output" }
                    return
                }
                if ($LegacyCheck) {
                    if ($code -ne 0 -or !$report.legacyCheck -or !$report.environment.flowPeersVerified -or
                            $report.environment.integratedClaimFlow -or $report.environment.issueValues -or
                            ($report.verifiedRoutes -join ',') -ne 'BROKER,SQL_INBOX') {
                        throw '回退验证没有通过'
                    }
                    Write-Host "回退验证通过，记录保存在 $output"
                    return
                }
                if ($formal600 -and $Scenarios -contains 'mixed') {
                    $first = @($report | Where-Object scenario -eq 'mixed')
                    if ($first.Count -ne 1 -or $first[0].round -ne 1 -or $first[0].hotWindowDurationSeconds -ne $profile.Hot) {
                        throw '本次独立启动缺少唯一且时长正确的首轮混合报告'
                    }
                }
                foreach ($row in $report) {
                    if ($StoreLockControl -and (!$row.storeLockControl -or !$row.storeLockControl.waiters.Count)) {
                        throw '未证实门店等待所持的活动行锁，对照无效'
                    }
                    $storage = $row.environment.mysqlStorage
                    $expectedType = if ($MysqlStorageRoot) { 'bind' } else { 'volume' }
                    if ($storage.mountType -ne $expectedType -or $storage.readWrite -ne $true -or
                            ($MysqlStorageRoot -and ($storage.hostFilesVerified -ne $true -or
                                $storage.hostRoot -ne $storageParent.Root.FullName))) {
                        throw 'MySQL 数据挂载与本轮要求不一致'
                    }
                    if ($SqlInbox -and $IngressDiagnostics -and $HotApiConnections -gt 0) {
                        if ($row.environment.ingressOutput -ne $IngressOutput -or
                                ($IngressOutput -eq 'Batch' -and -not $row.inboxBatchTimings.batchedOutput) -or
                                ($IngressOutput -eq 'Quiet' -and $row.ingressTraceTimings.accepted.matchedTraces -ne 0)) {
                            throw '入口逐笔输出与指定模式不符，请核查探针和日志'
                        }
                        if ($IngressOutput -eq 'Batch' -and (-not $row.inboxBatchTracesComplete -or
                                -not $row.inboxFinishBreakdownComplete -or -not $row.ingressTraceTimings.receiptTimings.complete)) {
                            throw '批量输出缺少事务或回执记录，本轮不能用于比较输出耗时'
                        }
                        $mode = if ($HotApiIsolatedSessionRedis) { 'ISOLATED' } else { 'SHARED' }
                        if ($row.ingressTraceTimings.sessionRedisConnection -ne $mode) {
                            throw "未核实热门入口会话 Redis 连接方式 $mode，不能用于对照"
                        }
                        if ($row.environment.hotApiTier1 -isnot [bool] -or $row.environment.hotApiTier1 -ne $HotApiTier1.IsPresent -or
                                $row.compilationScope.verified -isnot [bool] -or -not $row.compilationScope.verified) {
                            throw '热门 API 编译参数与当前组不符或未核实各进程的实际编译参数，不能用于对照'
                        }
                    }
                    if ($HotApiAtomicSessionTouch -and $SqlInbox -and $IngressDiagnostics -and $row.hotDelivery.accepted -gt 0) {
                        $receipts = $row.ingressTraceTimings.receiptTimings
                        $operations = $receipts.all.sessionOperations
                        if (-not $row.environment.hotApiAtomicSessionTouch -or -not $receipts.complete -or
                                $operations.samples -ne $row.hotDelivery.accepted -or $operations.beforeFlush.calls.script -lt 1) {
                            throw '回执分段不完整或未观察到刷新前的原子会话续期，不能用于优化对照'
                        }
                    }
                    if ($row.environment.integratedClaimFlow -ne $IntegratedClaimFlow.IsPresent -or
                            $row.environment.issueValues -ne $IssueValues.IsPresent -or
                            $row.environment.issueStages -ne $IssueStages.IsPresent -or
                            ($IntegratedClaimFlow -and ($row.inboxAdmissionBatchSize -ne $InboxAdmissionBatchSize -or
                                $row.environment.inboxWakeupMs -ne $InboxWakeupMs -or
                                $row.environment.inboxWakeupRows -ne $InboxWakeupRows -or
                                $row.workerBatchSize -ne $WorkerBatchSize -or
                                $row.environment.resultVoucherBatchSize -ne $ResultVoucherBatchSize -or
                                $row.environment.directWaitMs -ne $DirectWaitMs -or
                                $row.environment.directBurstWaitMs -ne $DirectBurstWaitMs -or
                                $row.resultProtocol -ne $resultProtocol))) {
                        throw '本轮联合改造实际配置与请求不符'
                    }
                    $results.Add($row)
                }
            } catch {
                if ($WorkerCapacity) { throw }
                $failed += "$caseName/$start"
                Write-Warning "未读取到有效的压测报告 $output。$($_.Exception.Message)"
            }
        }
        foreach ($scenario in $Scenarios) {
            $rows = @($results | Where-Object { $_.scenario -eq $scenario -and
                        (-not $Both600Windows -or $_.hotWindowDurationSeconds -eq $profile.Hot) })
            $passed = @($rows | Where-Object targetMet).Count
            if ($SqlInbox) {
                Write-Host "$caseName $scenario 历史 targetMet（含 Broker 采样，不用于 SQL 验收）$passed/$Rounds 轮"
            } else {
                Write-Host "$caseName $scenario 业务和服务目标通过 $passed/$Rounds 轮"
            }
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
            if ($diagnosticWarmup) {
                Write-Host "$caseName $scenario 本次仅用于诊断，不计入正式验收"
            } elseif ($scenario -in @('burst','mixed')) {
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
