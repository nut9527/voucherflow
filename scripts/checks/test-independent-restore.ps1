#Requires -Version 7.2
# 新进程只接收空目标名，用只读凭据从远端发现归档，不继承源进程的位点和函数。
param([Parameter(Mandatory)][ValidatePattern('^copy-[0-9a-f]{20}$')][string]$ToRun)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot '../lib/project-runtime.ps1')
$client = Join-Path $PSScriptRoot '../recovery/sql-offsite.ps1'
$root = Join-Path (Get-VfProjectRoot) '.local/recovery'
function Read-TestRow($Id, $Sql) {
    $row = docker exec $Id sh -ec 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -N -B voucherflow -e "$1"' sh $Sql
    if ($LASTEXITCODE) { throw 'Recovery query failed.' }
    return $row
}
$correct = $env:VF_SQL_BACKUP_KEY
$rejected = $false
try {
    $env:VF_SQL_BACKUP_KEY = [Convert]::ToBase64String([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
    $null = & $client -Action Catalog 2>$null
} catch { $rejected = $_.Exception.Message -like 'Cannot read the independent backup catalog*' }
finally { $env:VF_SQL_BACKUP_KEY = $correct }
if (!$rejected -or (Test-Path -LiteralPath (Join-Path $root $ToRun))) { throw 'Wrong key did not fail closed.' }

$watch = [Diagnostics.Stopwatch]::StartNew()
$catalog = & $client -Action Catalog
$latest = $catalog.indexes[0]
if ($catalog.indexes.Count -ne 3 -or $latest.keyVersion -cne 'drill-v1' -or !$latest.observedAt -or
    $catalog.rejected.Count -ne 1 -or $catalog.rejected[0].run -cne 'check-0' -or
    $catalog.rejected[0].checkpoint -cne '000001-0000000001' -or $catalog.rejected[0].reason -cne 'INVALID_INDEX' -or
    (Test-Path -LiteralPath (Join-Path $root $latest.run))) { throw 'Expected independent catalog and no local source.' }
$watch.Stop()
$catalogMs = $watch.ElapsedMilliseconds
# 显式指定错误版本，但保留正确密钥。绕过目录直接取件也应被拒绝。负例耗时不计入恢复时长。
$savedVersion = $env:VF_SQL_BACKUP_KEY_VERSION
$catalogRejected = $false
$fetchRejected = $false
try {
    $env:VF_SQL_BACKUP_KEY_VERSION = 'DRILL-v1'
    try { $null = & $client -Action Catalog 2>$null }
    catch { $catalogRejected = $_.Exception.Message -like 'Cannot read the independent backup catalog*' }
    try { $null = & $client -Action Fetch -Run $latest.run -Checkpoint $latest.checkpoint -ToRun $ToRun 2>$null }
    catch { $fetchRejected = $_.Exception.Message -like 'Offsite Fetch failed*' }
    if (!$catalogRejected -or !$fetchRejected -or (Test-Path -LiteralPath (Join-Path $root $ToRun))) {
        throw 'Mismatched backup key version did not fail closed.'
    }
    $env:VF_SQL_BACKUP_KEY_VERSION = $latest.keyVersion
    $watch.Start()
    $copy = & $client -Action Fetch -Run $latest.run -Checkpoint $latest.checkpoint -ToRun $ToRun
} finally { $env:VF_SQL_BACKUP_KEY_VERSION = $savedVersion }
$downloadMs = $watch.ElapsedMilliseconds - $catalogMs
$db = $null
try {
    $db = & (Join-Path $PSScriptRoot '../recovery/sql-log-recovery.ps1') -Action Restore -Run $ToRun -Checkpoint $latest.checkpoint
    $values = Read-TestRow $db.container 'SELECT GROUP_CONCAT(id ORDER BY id) FROM receipts'
    $payload = Read-TestRow $db.container 'SELECT COUNT(*) FROM archive_payload WHERE contents=REPEAT(0x41,2100000)'
    if ($values -ne '1,2,3,4' -or $db.segments -ne 2 -or $copy.blocks -le $copy.files -or $payload -ne '1') {
        throw 'Unexpected remote recovery content.'
    }
    $watch.Stop()
    [pscustomobject]@{ result='PASS'; transport='local Docker HTTPS'; checkpoints=$catalog.indexes.Count
        files=$copy.files; bytes=$copy.bytes; blocks=$copy.blocks; checkpoint=$latest.checkpoint
        keyVersion=$latest.keyVersion; discoveredWithoutSource=$true; readOnlyCredential=$true
        rejectedIndexes=$catalog.rejected; catalogVersionRejected=$catalogRejected; fetchVersionRejected=$fetchRejected
        invalidKeyRejected=$rejected; multiBlockSnapshotVerified=$true; receipts=$values; excludedAfterCutoff=5
        catalogMs=$catalogMs; fetchAndVerifyMs=$downloadMs; recoveryMs=$watch.ElapsedMilliseconds
    } | ConvertTo-Json -Compress
} finally {
    if ($db.container -like "vf-sql-$ToRun-*") {
        $null = docker stop -t 10 $db.container
        if ($LASTEXITCODE) { throw 'Could not stop the isolated recovery container.' }
    }
}
