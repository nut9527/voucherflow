#Requires -Version 7.2
# 全程无端口、无宿主卷。自动归档专项可复用同一隔离夹具。
param([switch]$SingleSegment, [scriptblock]$ArchiveSteps, [scriptblock]$OfflineSteps)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot '../lib/project-runtime.ps1')
if ([bool]$ArchiveSteps -ne [bool]$OfflineSteps) { throw 'Both archive and offline steps are required.' }
$run = 'check-' + [guid]::NewGuid().ToString('N').Substring(0,20)
$root = Get-VfProjectRoot
$command = Join-Path $PSScriptRoot '../recovery/sql-log-recovery.ps1'
$image = 'mysql:8.4@sha256:a81d043930e51745522bd5c430961cf8286f0a23f0a9a2a6e0108f7ea71b0902'
$folder = Join-Path $root ".local/recovery/$run"
if (Test-Path -LiteralPath $folder) { throw 'Expected a fresh test run.' }
$sourceId = $null
$previous = $env:MYSQL_ROOT_PASSWORD

function Invoke-VfTestQuery([string]$Id, [string]$Sql) {
    $row = docker exec $Id sh -ec 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -N -B voucherflow -e "$1"' sh $Sql
    if ($LASTEXITCODE) { throw 'Isolated SQL fixture failed.' }
    return $row
}
function Test-VfRestoreReceipts($Archive, [string]$Expected, [int]$Segments) {
    $parameters = @{ Action='Restore'; Run=$run }
    if ($Archive.checkpoint) { $parameters.Checkpoint = $Archive.checkpoint }
    $restored = $null
    try {
        $restored = & $command @parameters
        $values = Invoke-VfTestQuery $restored.container 'SELECT GROUP_CONCAT(id ORDER BY id) FROM receipts'
        if ($values -ne $Expected -or $restored.segments -ne $Segments -or $Archive.segments -ne $Segments -or
            $restored.end -cne $Archive.end -or $restored.offset -ne $Archive.offset -or
            $restored.state -cne 'AWAITING_RECONCILIATION') {
            throw 'Unexpected recovery range.'
        }
        return $values
    } finally {
        if ($restored -and $restored.container -like "vf-sql-$run-*") {
            $null = docker stop -t 10 $restored.container
            if ($LASTEXITCODE) { throw 'Could not stop the isolated restore.' }
        }
    }
}
try {
    $env:MYSQL_ROOT_PASSWORD = [guid]::NewGuid().ToString('N')
    $sourceId = docker run --rm -d --pull=never --network none --label "com.docker.compose.project=$run" `
        --label com.docker.compose.service=mysql -e MYSQL_DATABASE=voucherflow -e MYSQL_ROOT_PASSWORD $image
    if ($LASTEXITCODE -or $sourceId -notmatch '^[a-f0-9]{64}$') { throw 'Cannot start source.' }
    $deadline = [datetime]::UtcNow.AddSeconds(90)
    do {
        $null = docker exec $sourceId sh -ec 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -h127.0.0.1 -D voucherflow -e "SELECT 1"' 2>$null
        if (!$LASTEXITCODE) { break }
        if ([datetime]::UtcNow -ge $deadline) { throw 'Source not ready.' }
        Start-Sleep -Milliseconds 750
    } while ($true)
    Invoke-VfTestQuery $sourceId @'
CREATE TABLE flyway_schema_history(success BOOLEAN NOT NULL);
INSERT INTO flyway_schema_history VALUES(1);
CREATE TABLE receipts(id INT PRIMARY KEY);
INSERT INTO receipts VALUES(1);
'@
    if ($ArchiveSteps) {
        # --hex-blob 后快照跨越 4 MiB 分块边界，验证异地取回能按顺序拼接。
        Invoke-VfTestQuery $sourceId @'
CREATE TABLE archive_payload(id INT PRIMARY KEY, contents MEDIUMBLOB NOT NULL);
INSERT INTO archive_payload VALUES(1,REPEAT(0x41,2100000));
'@
    }
    $null = & $command -Action Snapshot -Project $run -Run $run
    Invoke-VfTestQuery $sourceId 'INSERT INTO receipts VALUES(2)'
    if ($ArchiveSteps) {
        $archive = & $ArchiveSteps $run $sourceId $command
    } else {
        if (!$SingleSegment) { Invoke-VfTestQuery $sourceId 'FLUSH BINARY LOGS' }
        Invoke-VfTestQuery $sourceId 'INSERT INTO receipts VALUES(3)'
        $archive = & $command -Action Archive -Project $run -Run $run
        # 此记录晚于截止点，必须排除。源库在恢复前彻底退出。
        Invoke-VfTestQuery $sourceId 'INSERT INTO receipts VALUES(4)'
    }
    $sourceStopAt = [datetimeoffset]::UtcNow
    $null = docker stop -t 10 $sourceId
    if ($LASTEXITCODE) { throw 'Source stop failed.' }
    $sourceId = $null
    if ($OfflineSteps) {
        $report = & $OfflineSteps $run $archive
        if ($report.timing) {
            $age = [math]::Ceiling(($sourceStopAt-$report.timing.observedAt).TotalMilliseconds)
            $report.timing | Add-Member -NotePropertyName ageAtStopMs -NotePropertyValue $age
        }
        return $report
    }
    $segments = if ($SingleSegment) { 1 } else { 2 }
    $values = Test-VfRestoreReceipts $archive '1,2,3' $segments
    [pscustomobject]@{ result='PASS'; segments=$segments; receipts=$values; excludedAfterCutoff=4; sourceOffline=$true }
} finally {
    $env:MYSQL_ROOT_PASSWORD = $previous
    if ($sourceId -match '^[a-f0-9]{64}$') { $null = docker stop -t 10 $sourceId }
    # 只清理此次测试新建的归档，逐层验证路径，拒绝跨链接清理。
    $expected = [IO.Path]::GetFullPath((Join-Path $root ".local/recovery/$run"))
    if ($run -match '^check-[0-9a-f]{20}$' -and (Test-Path -LiteralPath $folder)) {
        $item = Get-Item -Force -LiteralPath $folder
        if ($item.FullName -ne $expected -or
            (($item.Attributes -bor $item.Parent.Attributes -bor $item.Parent.Parent.Attributes) -band [IO.FileAttributes]::ReparsePoint) -or
            @(Get-ChildItem -LiteralPath $expected -Force -Recurse -Attributes ReparsePoint).Count) {
            throw 'Unexpected test archive location.'
        }
        Remove-Item -LiteralPath $expected -Recurse -Force
    }
}
