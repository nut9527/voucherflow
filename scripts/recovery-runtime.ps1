# 提供成对快照与恢复共用的制品识别、数据库核验和健康检查函数。
. (Join-Path $PSScriptRoot 'compose-context.ps1')

# 同时记录容器镜像和 JAR 摘要，供恢复端核对运行版本。
function Get-RecoveryArtifacts {
    param([string[]]$ComposeArguments)
    $artifacts = [ordered]@{}
    foreach ($service in @('app', 'supplier')) {
        $id = docker @ComposeArguments ps -q $service
        if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace($id)) { throw "Missing running $service artifact." }
        $image = docker inspect --format '{{.Image}}' $id
        if ($LASTEXITCODE -ne 0) { throw "Cannot inspect $service artifact." }
        $jar = if ($service -eq 'app') { '/app/voucherflow.jar' } else { '/app/supplier-simulator.jar' }
        $digest = docker @ComposeArguments exec -T $service sha256sum $jar
        if ($LASTEXITCODE -ne 0 -or $digest -notmatch '^([0-9a-f]{64})\s') { throw "Cannot hash $service artifact." }
        $artifacts[$service] = [ordered]@{ imageId = $image; jarSha256 = $Matches[1] }
    }
    return $artifacts
}

# 在指定容器和数据库执行只读核验。
function Invoke-RecoverySql {
    param([string[]]$ComposeArguments, [string]$Service, [string]$Database, [string]$Sql)
    $result = $Sql | docker @ComposeArguments exec -T $Service sh -c `
        'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql --binary-mode --local-infile=0 -uroot -N -B --raw -D "$1"' sh $Database
    if ($LASTEXITCODE -ne 0) { throw "Database verification failed for $Service/$Database" }
    return $result
}

# 汇总各表行数、内容校验值和迁移历史，作为恢复后的比对基准。
function Get-RecoveryDatabaseManifest {
    param([string[]]$ComposeArguments, [string]$Service, [string]$Database)
    $tables = @(Invoke-RecoverySql $ComposeArguments $Service $Database `
        "SELECT table_name FROM information_schema.tables WHERE table_schema=DATABASE() AND table_type='BASE TABLE' ORDER BY table_name")
    $facts = @()
    foreach ($table in $tables) {
        if ($table -notmatch '^[a-z0-9_]+$') { throw 'Unexpected table identifier in recovery scope.' }
        $count = Invoke-RecoverySql $ComposeArguments $Service $Database "SELECT COUNT(*) FROM $table"
        $checksum = Invoke-RecoverySql $ComposeArguments $Service $Database "CHECKSUM TABLE $table EXTENDED"
        $facts += [ordered]@{ table = $table; rows = [long]$count; checksum = ([string]$checksum).Split("`t")[1] }
    }
    $migrations = @(Invoke-RecoverySql $ComposeArguments $Service $Database `
        "SELECT JSON_OBJECT('version',version,'checksum',checksum,'success',success) FROM flyway_schema_history ORDER BY installed_rank" |
        ForEach-Object { $_ | ConvertFrom-Json })
    return [ordered]@{ tables = $facts; migrations = $migrations }
}

# 记录供应商订单的业务状态与任务状态，供恢复后的终态验证使用。
function Get-RecoveryOrders {
    param([string[]]$ComposeArguments, [string]$Database)
    $sql = @'
SELECT JSON_OBJECT('orderId',CAST(id AS CHAR),'campaignId',CAST(campaign_id AS CHAR),
 'requestNo',request_no,'status',status,'jobState',job_state,'revision',revision)
FROM fulfillment_orders WHERE fulfillment_mode='SUPPLIER' ORDER BY id
'@
    return @(Invoke-RecoverySql $ComposeArguments mysql $Database $sql | ForEach-Object { $_ | ConvertFrom-Json })
}

function Get-RecoveryAcceptedClaims {
    param([string[]]$ComposeArguments)
    $entries = @(docker @ComposeArguments exec -T redis redis-cli -e --raw ZRANGE 'vf:{claim-queue}:accepted' 0 -1 WITHSCORES | Where-Object { $_ })
    if ($LASTEXITCODE -ne 0 -or $entries.Count % 2 -ne 0) { throw 'Cannot read accepted claim IDs from Redis.' }
    if (!$entries.Count) { return }
    # 在已停写的源上读取各活动索引。旧索引可能没有活动归属。
    $campaigns = @{}
    $keys = @(docker @ComposeArguments exec -T redis redis-cli -e --scan --pattern 'vf:{claim-queue}:campaign:*:accepted' | Where-Object { $_ } | Sort-Object -Unique)
    if ($LASTEXITCODE -ne 0) { throw 'Cannot enumerate campaign admission indexes.' }
    foreach ($key in $keys) {
        if ($key -notmatch '^vf:\{claim-queue\}:campaign:([1-9][0-9]*):accepted$') { throw 'Invalid campaign admission key.' }
        $campaignId = [long]$Matches[1]
        $ids = @(docker @ComposeArguments exec -T redis redis-cli -e --raw ZRANGE $key 0 -1 | Where-Object { $_ })
        if ($LASTEXITCODE -ne 0) { throw 'Cannot read a campaign admission index.' }
        foreach ($member in $ids) {
            $id = ([guid]$member).ToString()
            if ($campaigns.ContainsKey($id)) { throw 'Conflicting campaign admission indexes.' }
            $campaigns[$id] = $campaignId
        }
    }
    for ($i = 0; $i -lt $entries.Count; $i += 2) {
        $id = ([guid]$entries[$i]).ToString()
        [pscustomobject]@{ id = $id; acceptedAtMs = [long]$entries[$i + 1]; campaignId = $campaigns[$id] }
    }
}

function Restore-RecoveryAcceptedClaims {
    param([string[]]$ComposeArguments, [object[]]$Claims)
    if (!$Claims.Count) { return }
    $commands = @(foreach ($claim in $Claims) {
        $member = "$([long]$claim.acceptedAtMs) $([guid]$claim.id)"
        "ZADD vf:{claim-queue}:accepted $member"
        if ($claim.PSObject.Properties['campaignId'] -and $null -ne $claim.campaignId) {
            $campaignId = [long]$claim.campaignId
            if ($campaignId -le 0) { throw 'Invalid campaign in queue snapshot.' }
            "ZADD vf:{claim-queue}:campaign:${campaignId}:accepted $member"
        }
    })
    $replies = @($commands | docker @ComposeArguments exec -T redis redis-cli -e --raw)
    if ($LASTEXITCODE -ne 0 -or $replies.Count -ne $commands.Count -or @($replies -ne '1').Count) {
        throw 'Isolated queue admission index differs from the snapshot.'
    }
}

function Get-RecoveryDecisionCount {
    param([string[]]$ComposeArguments, [string]$Database, [object[]]$Claims)
    if (!$Claims.Count) { return 0 }
    $ids = ($Claims | ForEach-Object { "'{0}'" -f ([guid]$_.id) }) -join ','
    $sql = @"
SELECT COUNT(*) FROM claim_results r LEFT JOIN fulfillment_orders o ON o.id=r.order_id
WHERE r.claim_id IN ($ids) AND (r.rejection IS NOT NULL OR (o.user_id=r.user_id AND o.campaign_id=r.campaign_id))
"@
    return [long](Invoke-RecoverySql $ComposeArguments mysql $Database $sql)
}

function Wait-RecoveryHealth {
    param([string]$Url)
    for ($attempt = 0; $attempt -lt 45; $attempt++) {
        try {
            $health = Invoke-RestMethod $Url -TimeoutSec 3
            if ($health.status -eq 'UP') { return }
        } catch { }
        Start-Sleep -Seconds 2
    }
    throw "Recovery service did not become ready: $Url"
}
