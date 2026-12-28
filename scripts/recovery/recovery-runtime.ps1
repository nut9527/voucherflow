# 提供成对快照与恢复共用的制品识别、数据库核验和健康检查函数。
. (Join-Path $PSScriptRoot '../lib/project-runtime.ps1')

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

function Get-RecoveryRedisClaims {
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

# 停写后只导出尚无最终决定的发送记录。已提交决定优先于发送确认和缓存。
function Get-RecoveryBrokerLedger {
    param([string[]]$ComposeArguments, [string]$Database)
    $query = @'
SELECT JSON_OBJECT('id',a.claim_id,'campaignId',a.campaign_id,'userId',a.user_id,
 'engine',a.engine_version,
 'acceptedAtMs',TIMESTAMPDIFF(MICROSECOND,'1970-01-01',a.confirmed_at) DIV 1000,
 'conflict',IF(r.claim_id IS NULL AND owner.claim_id IS NULL,0,1))
FROM broker_claim_admissions a
LEFT JOIN claim_results r ON r.claim_id=a.claim_id
LEFT JOIN claim_results owner ON owner.campaign_id=a.campaign_id AND owner.user_id=a.user_id
LEFT JOIN fulfillment_orders o ON o.id=r.order_id
WHERE r.claim_id IS NULL OR r.user_id<>a.user_id OR r.campaign_id<>a.campaign_id
 OR (r.rejection IS NULL AND (o.id IS NULL OR o.user_id<>a.user_id OR o.campaign_id<>a.campaign_id))
ORDER BY a.claim_id
'@
    foreach ($line in (Invoke-RecoverySql $ComposeArguments mysql $Database $query)) {
        $row = $line | ConvertFrom-Json
        if ($row.conflict) { throw 'Broker admission conflicts with a decision or order.' }
        [pscustomobject]@{
            id=([guid]$row.id).ToString(); campaignId=[long]$row.campaignId; userId=[long]$row.userId
            engine=[int]$row.engine; acceptedAtMs=$row.acceptedAtMs
        }
    }
}

function Get-RecoveryBrokerManifest {
    param([string[]]$ComposeArguments, [string[]]$Tables, [switch]$LedgerOnly)
    $hasLedger = 'broker_claim_admissions' -in $Tables
    if ($LedgerOnly -and !$hasLedger) { throw 'Ledger-only snapshot requires V21.' }
    $confirmed = [ordered]@{}
    $unknown = [ordered]@{}
    if ($hasLedger) {
        foreach ($entry in (Get-RecoveryBrokerLedger $ComposeArguments voucherflow)) {
            if ($entry.engine -ne 1) { throw 'Drain or reconcile Broker unit-pool submissions before paired recovery.' }
            if ($null -eq $entry.acceptedAtMs) { $unknown[$entry.id] = $entry }
            else { $confirmed[$entry.id] = $entry }
        }
    }
    $ledgerCount = $confirmed.Count
    $redisCount = $null
    $missing = $null
    if (!$LedgerOnly) {
        # 滚动升级前的消息没有 V21 行。只为兼容历史积压合并旧索引，不能把发送中推断为已确认。
        $cached = @(Get-RecoveryRedisClaims $ComposeArguments)
        $redisCount = $cached.Count
        $missing = $ledgerCount
        $decided = @{}
        foreach ($id in (Get-RecoveryDecidedIds $ComposeArguments voucherflow $cached)) { $decided[$id] = $true }
        foreach ($old in $cached) {
            if ($decided.ContainsKey($old.id) -or $unknown.Contains($old.id)) { continue }
            if ($confirmed.Contains($old.id)) {
                $row = $confirmed[$old.id]
                if ($null -ne $old.campaignId -and $old.campaignId -ne $row.campaignId) {
                    throw 'Broker campaign differs between MySQL and Redis.'
                }
                $missing--
            } else { $confirmed[$old.id] = $old }
        }
    }
    [pscustomobject]@{
        source = if ($LedgerOnly) { 'MYSQL' } elseif ($hasLedger) { 'MYSQL_AND_LEGACY_REDIS' } else { 'LEGACY_REDIS' }
        confirmed = @($confirmed.Values)
        unconfirmed = @($unknown.Values)
        ledgerPending = $ledgerCount
        redisEntries = $redisCount
        missingFromRedis = $missing
    }
}

function Assert-RecoveryBrokerLedger {
    param([string[]]$ComposeArguments, [string]$Database, $Manifest)
    if ('broker_claim_admissions' -notin $Manifest.main.tables.table) { return }
    $expected = @{}
    foreach ($group in 'acceptedClaims','unconfirmedClaims') {
        foreach ($item in $Manifest.$group) {
            if (($group -eq 'acceptedClaims') -ne ($null -ne $item.acceptedAtMs)) {
                throw 'Broker confirmation status differs from the snapshot.'
            }
            if (!$item.userId) {
                if ($group -eq 'unconfirmedClaims') { throw 'Missing owner of unconfirmed submission.' }
                continue
            }
            if ($expected.ContainsKey($item.id)) { throw 'Repeated broker claim in snapshot.' }
            $expected[$item.id] = $item
        }
    }
    foreach ($row in (Get-RecoveryBrokerLedger $ComposeArguments $Database)) {
        $item = $expected[$row.id]
        if (!$item -or $row.campaignId -ne $item.campaignId -or $row.userId -ne $item.userId -or
            $row.engine -ne $item.engine -or $row.acceptedAtMs -ne $item.acceptedAtMs) {
            throw 'Restored broker ledger differs from the snapshot.'
        }
        $expected.Remove($row.id)
    }
    if ($expected.Count) { throw 'Missing rows in restored broker ledger.' }
}

function Restore-RecoveryAcceptedClaims {
    param([string[]]$ComposeArguments, [object[]]$Claims)
    if (!$Claims.Count) { return }
    $commands = @(foreach ($claim in $Claims) {
        if ($null -eq $claim.acceptedAtMs) { throw 'Unconfirmed submission cannot consume accepted capacity.' }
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

function Get-RecoveryDecidedIds {
    param([string[]]$ComposeArguments, [string]$Database, [object[]]$Claims)
    if (!$Claims.Count) { return }
    $values = ($Claims | ForEach-Object {
        "ROW('{0}',{1},{2})" -f ([guid]$_.id),([long]$_.campaignId),([long]$_.userId)
    }) -join ','
    $sql = @"
SELECT r.claim_id FROM (VALUES $values) AS a(claim_id,campaign_id,user_id)
JOIN claim_results r ON r.claim_id=a.claim_id LEFT JOIN fulfillment_orders o ON o.id=r.order_id
WHERE (a.campaign_id=0 OR a.campaign_id=r.campaign_id) AND (a.user_id=0 OR a.user_id=r.user_id)
AND (r.rejection IS NOT NULL OR (o.user_id=r.user_id AND o.campaign_id=r.campaign_id))
"@
    Invoke-RecoverySql $ComposeArguments mysql $Database $sql
}

function Get-RecoveryDecisionCount {
    param([string[]]$ComposeArguments, [string]$Database, [object[]]$Claims)
    return @(Get-RecoveryDecidedIds $ComposeArguments $Database $Claims).Count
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
