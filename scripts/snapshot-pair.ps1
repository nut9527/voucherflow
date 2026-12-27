# 暂停两端写入后保存成对数据库快照、抢券队列及对应运行制品信息。
param(
    [Parameter(Mandatory)][ValidatePattern('^[a-z0-9][a-z0-9-]{0,30}$')][string]$Run,
    [switch]$PreparePending,
    [switch]$BrokerLedgerOnly
)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'recovery-runtime.ps1')
. (Join-Path $PSScriptRoot 'api-session.ps1')
. (Join-Path $PSScriptRoot 'load-local.ps1')
$root = [IO.Path]::GetFullPath((Split-Path -Parent $PSScriptRoot))
$files = @('compose.yaml', 'deploy/compose.container.yaml')
$compose = @(Get-ProjectComposeArguments -ComposeFiles $files) + @('--profile', 'linux')
$destination = Join-Path $root ".local/recovery/$Run/snapshot"
if (Test-Path -LiteralPath $destination) { throw 'Snapshot already exists; choose a new run.' }
# 源环境可能使用不同的 Compose 组合。按角色记录运行中的实例，保留缩容或手工暂停的状态。
function Get-RunningClaimWriters {
    foreach ($role in @('claim-hot-api', 'claim-inbox-worker', 'claim-worker', 'claim-unit-worker')) {
        $ids = @(docker ps --quiet --no-trunc --filter 'status=running' `
            --filter 'label=com.docker.compose.project=voucherflow-local' --filter "label=com.docker.compose.service=$role")
        if ($LASTEXITCODE -ne 0) { throw "Cannot inspect $role instances." }
        foreach ($id in $ids) { [pscustomobject]@{ role = $role; id = $id } }
    }
}
$claimWriters = @(Get-RunningClaimWriters)
$running = @(docker @compose ps --status running --services)
if ($LASTEXITCODE -ne 0 -or 'app' -notin $running -or 'supplier' -notin $running) {
    throw 'The source app and supplier services must both be running.'
}
$artifacts = Get-RecoveryArtifacts $compose
$restartClaimIds = @()
$pendingOrder = $null
try {
    # 可选地暂停供应商并创建待履约订单，作为恢复后续跑的验收样本。
    if ($PreparePending) {
        docker @compose stop -t 30 supplier
        if ($LASTEXITCODE -ne 0) { throw 'Could not stop the source supplier.' }
        $settings = Get-LocalSettings
        $admin = New-VfApiSession -BaseUrl 'http://127.0.0.1:8080' -Username 'admin-demo' -Password $settings['VF_DEMO_ADMIN_PASSWORD']
        try {
            $now = [datetime]::UtcNow
            $store = Invoke-VfApi $admin '/api/admin/stores' POST -ExpectedStatus 201 -Body @{name="recovery-$Run"}
            $campaign = Invoke-VfApi $admin '/api/admin/campaigns' POST -ExpectedStatus 201 -Body @{
                storeId=$store.id; redeemableItem='Recovery voucher'; usageRules='In store'
                name = "recovery-$Run"; description = '恢复验收'; totalStock = 2
                startAt = $now.AddMinutes(-1).ToString('o'); endAt = $now.AddHours(2).ToString('o')
                redeemEndAt = $now.AddHours(3).ToString('o'); fulfillmentMode = 'SUPPLIER'
                supplierId = 'simulator'; productCode = 'recovery'; contractVersion = 'v1'
            }
            $null = Invoke-VfApi $admin ('/api/admin/campaigns/' + $campaign.id + '/publish') POST
        } finally { Close-VfApiSession $admin }
        $user = New-VfApiSession -BaseUrl 'http://127.0.0.1:8080' -Username 'user-demo' -Password $settings['VF_DEMO_USER_PASSWORD']
        try { $pendingOrder = Invoke-VfApi $user ('/api/campaigns/' + $campaign.id + '/claim') POST -ExpectedStatus 202 }
        finally { Close-VfApiSession $user }
        $durable = $false
        $orderId = [long]$pendingOrder.orderId
        for ($attempt = 0; $attempt -lt 40; $attempt++) {
            $state = Invoke-RecoverySql $compose mysql voucherflow "SELECT job_state FROM fulfillment_orders WHERE id=$orderId"
            if ($state -in @('READY', 'RUNNING', 'PAUSED')) { $durable = $true; break }
            Start-Sleep -Seconds 1
        }
        if (!$durable) { throw 'The new order did not reach durable worker registration.' }
    }
    # 先停止两端写入，再读取清单与导出数据，使两个数据库处于同一业务边界。
    if ($claimWriters.Count) {
        $restartClaimIds = @($claimWriters.id)
        docker stop -t 45 @restartClaimIds
        if ($LASTEXITCODE -ne 0) { throw 'Claim writers did not stop.' }
    }
    docker @compose stop -t 45 app supplier
    if ($LASTEXITCODE -ne 0) { throw 'Source writers did not stop cleanly.' }
    $active = @(docker @compose ps --status running --services)
    if ($LASTEXITCODE -ne 0 -or 'app' -in $active -or 'supplier' -in $active -or @(Get-RunningClaimWriters).Count) {
        throw 'Cannot confirm source writers are stopped.'
    }
    $main = Get-RecoveryDatabaseManifest $compose mysql voucherflow
    # 成对恢复只重放 Broker 积压。V17 之前的快照没有 SQL 待办表。
    $sqlInbox = $null
    if ('claim_inbox' -in $main.tables.table) {
        $sqlInbox = Invoke-RecoverySql $compose mysql voucherflow @'
SELECT JSON_OBJECT('pending', (SELECT COUNT(*) FROM claim_inbox WHERE status='PENDING'),
                   'occupied', (SELECT COUNT(*) FROM claim_inbox_slots WHERE occupied=TRUE))
'@ | ConvertFrom-Json
        if ($sqlInbox.pending -ne 0 -or $sqlInbox.occupied -ne 0) {
            throw "Drain the SQL inbox before paired recovery (pending=$($sqlInbox.pending), occupied=$($sqlInbox.occupied))."
        }
    }
    $supplier = Get-RecoveryDatabaseManifest $compose supplier-db vf_supplier
    $orders = @(Get-RecoveryOrders $compose voucherflow)
    $broker = Get-RecoveryBrokerManifest -ComposeArguments $compose -Tables $main.tables.table -LedgerOnly:$BrokerLedgerOnly
    $accepted = $broker.confirmed
    if ($broker.unconfirmed.Count) { Write-Warning 'Unconfirmed Broker sends require separate reconciliation.' }
    $undecided = $accepted.Count - (Get-RecoveryDecisionCount $compose voucherflow $accepted)
    New-Item -ItemType Directory -Path $destination -Force | Out-Null
    # Broker 停止后连同 commitlog、重试和消费位点归档，覆盖已受理但尚未落库的领取。
    if ('broker' -in $running) {
        docker @compose stop -t 45 broker
        if ($LASTEXITCODE -ne 0) { throw 'Source broker did not stop.' }
    }
    $storeDirectory = Join-Path $root '.local/rocketmq/store'
    $brokerHash = $null
    if (Test-Path -LiteralPath $storeDirectory -PathType Container) {
        $storeArchive = Join-Path $destination 'broker-store.tar.gz'
        tar -czf $storeArchive -C $storeDirectory .
        if ($LASTEXITCODE -ne 0) { throw 'Broker store backup failed.' }
        $brokerHash = (Get-FileHash -LiteralPath $storeArchive -Algorithm SHA256).Hash
    } elseif ($accepted.Count -or $broker.unconfirmed.Count -or 'broker' -in $running) {
        throw 'Missing source broker storage for queued claims.'
    }
    $dumps = @{}
    foreach ($service in @('mysql', 'supplier-db')) {
        $backup = & (Join-Path $PSScriptRoot 'backup-local.ps1') -Service $service -ComposeFiles $files
        $path = Join-Path $destination "$service.sql"
        Move-Item -LiteralPath $backup.Path -Destination $path
        $dumps[$service] = [ordered]@{ file = "$service.sql"; sha256 = $backup.Hash }
    }
    [ordered]@{
        run = $Run; sourceProject = 'voucherflow-local'
        writersStopped = @('app', 'supplier') + @($claimWriters | Select-Object -ExpandProperty role -Unique)
        claimWorkersStopped = @($claimWriters | Where-Object role -ne 'claim-hot-api').Count
        sqlInbox = $sqlInbox
        main = $main; supplier = $supplier; orders = $orders; pendingOrderId = $pendingOrder.orderId
        dumps = $dumps
        artifacts = $artifacts
        brokerStoreSha256 = $brokerHash; acceptedClaims = $accepted; undecidedClaimCount = $undecided
        unconfirmedClaims = $broker.unconfirmed
        brokerInventory = $broker | Select-Object source,ledgerPending,redisEntries,missingFromRedis
    } | ConvertTo-Json -Depth 12 | Set-Content -LiteralPath (Join-Path $destination 'manifest.json') -Encoding utf8NoBOM
    Write-Host "Paired snapshot saved: $destination"
} finally {
    # 快照结束后恢复原环境服务运行。
    $restart = @('broker','supplier','app') | Where-Object { $_ -in $running }
    docker @compose start @restart
    $restartFailed = $LASTEXITCODE -ne 0
    if ($restartClaimIds.Count) {
        docker start @restartClaimIds
        if ($LASTEXITCODE -ne 0) { throw 'Claim writers did not restart.' }
    }
    if ($restartFailed) { throw 'Snapshot ended, but source writer restart failed.' }
    Wait-RecoveryHealth 'http://127.0.0.1:8090/actuator/health'
    Wait-RecoveryHealth 'http://127.0.0.1:8080/actuator/health/readiness'
}
