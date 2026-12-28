#Requires -Version 7.2
# 分离验证配对快照时的取证、合并、还原及核账，使用全新无端口 Compose 项目。
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot '../lib/project-runtime.ps1')
. (Join-Path $PSScriptRoot '../recovery/recovery-runtime.ps1')
$root = Get-VfProjectRoot
$project = 'vf-inventory-' + [guid]::NewGuid().ToString('N').Substring(0,16)
$file = Join-Path $root "$project.yaml"
if (Test-Path -LiteralPath $file) { throw 'Expected a fresh test project.' }
$compose = @('compose','--project-directory',$root,'-p',$project,'-f',$file)
$original = $env:MYSQL_ROOT_PASSWORD
function Invoke-TestIndex {
    param([string[]]$Command)
    $data = docker @compose exec -T redis redis-cli -e --raw @Command
    if ($LASTEXITCODE) { throw 'Redis fixture failed.' }
    $data
}
try {
    $env:MYSQL_ROOT_PASSWORD = [guid]::NewGuid().ToString('N')
    @'
services:
  mysql:
    image: mysql:8.4@sha256:a81d043930e51745522bd5c430961cf8286f0a23f0a9a2a6e0108f7ea71b0902
    network_mode: none
    environment: [MYSQL_ROOT_PASSWORD, MYSQL_DATABASE=voucherflow]
    healthcheck:
      test: ["CMD-SHELL", "MYSQL_PWD=$$MYSQL_ROOT_PASSWORD mysql -h127.0.0.1 -uroot -D voucherflow -e 'SELECT 1'"]
      interval: 2s
      timeout: 3s
      retries: 50
  redis:
    image: redis:7.4.2-alpine
    network_mode: none
'@ | Out-File -LiteralPath $file -Encoding utf8NoBOM -NoClobber
    $null = docker @compose up --pull never -d --wait --wait-timeout 115 2>&1
    if ($LASTEXITCODE) { throw 'Could not start inventory fixtures.' }
    $migration = Get-Content -LiteralPath (Join-Path $root 'src/main/resources/db/migration/V21__broker_claim_admissions.sql') -Raw
    $known,$gap,$uncertain,$done,$old = 1..5 | ForEach-Object { [guid]::NewGuid().ToString() }
    $seed = @"
$migration
CREATE TABLE fulfillment_orders(id BIGINT PRIMARY KEY,user_id BIGINT,campaign_id BIGINT);
CREATE TABLE claim_results(claim_id CHAR(36) PRIMARY KEY,campaign_id BIGINT,user_id BIGINT,order_id BIGINT,rejection VARCHAR(40));
INSERT INTO broker_claim_admissions(claim_id,campaign_id,user_id,engine_version,submitted_at,confirmed_at) VALUES
('$known',7,1,1,UTC_TIMESTAMP(3),'2026-01-01 00:00:00.001'),
('$gap',7,2,1,UTC_TIMESTAMP(3),'2026-01-01 00:00:00.002'),
('$uncertain',7,3,1,UTC_TIMESTAMP(3),NULL),
('$done',7,4,1,UTC_TIMESTAMP(3),NULL);
INSERT INTO claim_results VALUES('$done',7,4,NULL,'SOLD_OUT');
"@
    $null = Invoke-RecoverySql $compose mysql voucherflow $seed
    $index = 'vf:{claim-queue}:accepted'
    $byCampaign = 'vf:{claim-queue}:campaign:7:accepted'
    $null = Invoke-TestIndex @('ZADD',$index,1,$known,2,$old,3,$done)
    $null = Invoke-TestIndex @('ZADD',$byCampaign,1,$known,3,$done)
    $tables = @('broker_claim_admissions','claim_results')
    $mixed = Get-RecoveryBrokerManifest $compose $tables
    if ($mixed.confirmed.Count -ne 3 -or $mixed.missingFromRedis -ne 1 -or $mixed.redisEntries -ne 3 -or
        $old -notin $mixed.confirmed.id -or $gap -notin $mixed.confirmed.id -or $done -in $mixed.confirmed.id -or
        $mixed.unconfirmed.Count -ne 1 -or $mixed.unconfirmed[0].id -ne $uncertain) { throw 'Merge mismatch.' }
    $preUpgrade = Get-RecoveryBrokerManifest $compose @('claim_results')
    if ($preUpgrade.confirmed.Count -ne 2 -or $preUpgrade.source -ne 'LEGACY_REDIS') { throw 'Legacy snapshot mismatch.' }
    $null = docker @compose stop -t 5 redis 2>&1
    if ($LASTEXITCODE) { throw 'Cannot stop fixture Redis.' }
    $sql = Get-RecoveryBrokerManifest $compose $tables -LedgerOnly
    if ($sql.confirmed.Count -ne 2 -or $gap -notin $sql.confirmed.id -or $known -notin $sql.confirmed.id -or
        $sql.unconfirmed.Count -ne 1 -or $sql.unconfirmed[0].id -ne $uncertain) { throw 'SQL inventory mismatch.' }
    $manifest = @{main=@{tables=@(@{table=$tables[0]})}; acceptedClaims=$mixed.confirmed; unconfirmedClaims=$mixed.unconfirmed} |
        ConvertTo-Json -Depth 8 | ConvertFrom-Json
    Assert-RecoveryBrokerLedger $compose voucherflow $manifest
    $null = docker @compose up -d --pull never --force-recreate --renew-anon-volumes redis 2>&1
    if ($LASTEXITCODE) { throw 'Cannot start fresh recovery index.' }
    Restore-RecoveryAcceptedClaims $compose $manifest.acceptedClaims
    if ((Invoke-TestIndex @('ZCARD',$index)) -ne 3 -or (Invoke-TestIndex @('ZCARD',$byCampaign)) -ne 2 -or
        (Invoke-TestIndex @('ZSCORE',$byCampaign,$gap)) -ne '1767225600002' -or
        (Invoke-TestIndex @('ZSCORE',$index,$uncertain))) { throw 'Incorrect rebuilt Redis entries.' }
    $null = Invoke-RecoverySql $compose mysql voucherflow @"
INSERT INTO fulfillment_orders VALUES(11,1,7);
INSERT INTO claim_results VALUES('$known',7,1,11,NULL),('$gap',7,2,NULL,'SOLD_OUT'),('$old',8,5,NULL,'SOLD_OUT');
"@
    if ((Get-RecoveryDecisionCount $compose voucherflow $manifest.acceptedClaims) -ne 3 -or
        (Get-RecoveryDecisionCount $compose voucherflow $manifest.unconfirmedClaims) -ne 0) { throw 'Incorrect decision count.' }
    $null = Invoke-RecoverySql $compose mysql voucherflow "INSERT INTO claim_results VALUES('$uncertain',7,3,NULL,'SOLD_OUT')"
    if ((Get-RecoveryDecisionCount $compose voucherflow $manifest.unconfirmedClaims) -ne 1) { throw 'Missing late decision.' }
    $null = Invoke-RecoverySql $compose mysql voucherflow "INSERT INTO broker_claim_admissions(claim_id,campaign_id,user_id,engine_version,submitted_at) VALUES(UUID(),8,5,1,UTC_TIMESTAMP(3))"
    try {
        $null = Get-RecoveryBrokerManifest $compose $tables -LedgerOnly
        throw 'Conflicting identity passed verification.'
    } catch {
        if ($_.Exception.Message -notlike '*conflicts with a decision*') { throw }
    }
    [pscustomobject]@{ result='PASS'; redisOffline=$true; ledgerConfirmed=2; unconfirmed=1; missingFromRedis=1
        staleDecisionExcluded=$true; legacyIncluded=1; rebuiltGlobal=3; rebuiltCampaign=2; resolvedAfterReplay=4
        conflictingIdentityRejected=$true }
} finally {
    if (Test-Path -LiteralPath $file) {
        $null = docker @compose down -v -t 5 2>&1
        if ($LASTEXITCODE) { throw "Cannot release test project $project." }
        $item = Get-Item -LiteralPath $file -Force
        if ($item.DirectoryName -ne $root -or $item.Name -cnotmatch '^vf-inventory-[a-f0-9]{16}\.yaml$' -or
            ($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) { throw 'Unexpected fixture path.' }
        Remove-Item -LiteralPath $file
    }
    $env:MYSQL_ROOT_PASSWORD = $original
}
