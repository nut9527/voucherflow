#Requires -Version 7.2
# 只从指定 Compose 项目的主库导出。Verify 和 Restore 不访问源库，不启动业务。
[CmdletBinding()]
param(
    [Parameter(Mandatory)][ValidateSet('Snapshot','Archive','AutoArchive','Verify','Restore')][string]$Action,
    [Parameter(Mandatory)][ValidatePattern('^[a-z0-9][a-z0-9-]{0,30}$')][string]$Run,
    [ValidatePattern('^[a-z0-9][a-z0-9_-]{0,62}$')][string]$Project = 'voucherflow-local',
    [ValidatePattern('^[0-9]{6}-[0-9]{10}$')][string]$Checkpoint,
    [ValidateRange(1,86400)][int]$IntervalSeconds = 60,
    [ValidateRange(0,2147483647)][int]$Cycles = 0,
    [scriptblock]$OnCheckpoint
)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot '../lib/project-runtime.ps1')
if ($Checkpoint -and $Action -notin 'Verify','Restore') { throw 'Only Verify and Restore accept a checkpoint.' }
if ($Action -ne 'AutoArchive' -and ($OnCheckpoint -or $PSBoundParameters.ContainsKey('Cycles') -or
    $PSBoundParameters.ContainsKey('IntervalSeconds'))) { throw 'Polling options require AutoArchive.' }
$root = Get-VfProjectRoot
$dir = $root
foreach ($part in @('.local','recovery',$Run,'sql-log')) {
    $dir = Join-Path $dir $part
    if (Test-Path -LiteralPath $dir) {
        $item = Get-Item -LiteralPath $dir -Force
        if (!$item.PSIsContainer -or ($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
            throw 'Recovery path must stay inside this project.'
        }
    } elseif ($Action -eq 'Snapshot') {
        $null = New-Item -ItemType Directory -Path $dir
    } else { throw 'Snapshot directory missing.' }
}
$dump = Join-Path $dir 'snapshot.sql'
$info = Join-Path $dir 'snapshot.json'
$points = Join-Path $dir 'checkpoints'

function Invoke-VfLogDocker([string[]]$Command) {
    $value = docker @Command
    if ($LASTEXITCODE -ne 0) { throw "Docker $($Command[0]) failed during $Action" }
    $value
}
function Get-VfSourceRow([string]$Sql) {
    $command = 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot --batch --skip-column-names -D "$MYSQL_DATABASE" -e "$1"'
    $row = Invoke-VfLogDocker @('exec',$source,'sh','-ec',$command,'sh',$Sql)
    if (!$row -or $row -is [array]) { throw 'Expected a single MySQL status row.' }
    return $row.Split([char]9)
}
# 不经过 PowerShell 的文本管道，保留 SQL 和二进制日志的原始字节。
function Export-VfSourceFile([string]$Path, [string[]]$Arguments) {
    $start = [Diagnostics.ProcessStartInfo]::new('docker')
    $start.UseShellExecute = $false
    $start.RedirectStandardOutput = $true
    $start.CreateNoWindow = $true
    foreach ($arg in @('exec',$source,'sh','-ec') + $Arguments) { $start.ArgumentList.Add($arg) }
    $file = [IO.File]::Open($Path,[IO.FileMode]::CreateNew,[IO.FileAccess]::Write,[IO.FileShare]::None)
    $process = $null
    try {
        $process = [Diagnostics.Process]::Start($start)
        $copy = $process.StandardOutput.BaseStream.CopyToAsync($file)
        if (!$process.WaitForExit(240000)) { $process.Kill($true); throw 'Export timed out.' }
        $null = $copy.GetAwaiter().GetResult()
        if ($process.ExitCode -or !$file.Length) { throw 'Source export incomplete.' }
    } finally {
        $file.Dispose()
        if ($process) { $process.Dispose() }
    }
}
function Get-VfLogHash([string]$Path) {
    $item = Get-Item -LiteralPath $Path -Force
    if ($item.PSIsContainer -or ($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
        throw 'Expected a regular archive file.'
    }
    (Get-FileHash -LiteralPath $Path -Algorithm SHA256).Hash.ToLowerInvariant()
}
function Get-VfLogPosition([string]$Name, [long]$Offset) {
    if ($Name -cnotmatch '^([A-Za-z0-9_][A-Za-z0-9_-]*)\.([0-9]{6})$' -or
        [int]$Matches[2] -eq 0 -or $Offset -lt 4 -or $Offset -gt 9999999999) {
        throw 'Invalid binlog coordinate.'
    }
    [ordered]@{ name=$Name; offset=$Offset; prefix=$Matches[1]; number=[int]$Matches[2] }
}

function Get-VfLogSource {
    $source = Invoke-VfLogDocker @('ps','--no-trunc','--filter',"label=com.docker.compose.project=$Project",
        '--filter','label=com.docker.compose.service=mysql','--format','{{.ID}}')
    if (!$source -or $source -is [array] -or $source -notmatch '^[0-9a-f]{64}$') { throw 'Expected one running main MySQL container.' }
    $db,$uuid,$serverId,$format,$gtid,$base,$encryption,$version = Get-VfSourceRow 'SELECT DATABASE(),@@server_uuid,@@server_id,@@binlog_format,@@gtid_mode,@@log_bin_basename,@@binlog_encryption,@@version'
    if ($db -cne 'voucherflow' -or $format -ne 'ROW' -or $gtid -ne 'OFF' -or $version -notmatch '^8\.4\.' -or
        $encryption -ne '0' -or $base -cnotmatch '^/var/lib/mysql/[A-Za-z0-9_][A-Za-z0-9_-]*$') {
        throw 'Expected the project MySQL 8.4 ROW binlog configuration without GTID.'
    }
    return $source,$db,$uuid,$serverId
}

if ($Action -eq 'Snapshot') {
    if (Get-ChildItem -LiteralPath $dir -Force) { throw 'Choose a new snapshot run.' }
    $source,$db,$uuid,$serverId = Get-VfLogSource
    $command = 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysqldump -uroot --single-transaction --source-data=2 --no-tablespaces --skip-add-drop-table --set-gtid-purged=OFF --hex-blob --routines --triggers --default-character-set=utf8mb4 "$MYSQL_DATABASE"'
    Export-VfSourceFile $dump @($command)
    $point = $null
    $reader = [IO.File]::OpenText($dump)
    try {
        while ($null -ne ($line = $reader.ReadLine())) {
            if ($line -match "^-- CHANGE REPLICATION SOURCE TO SOURCE_LOG_FILE='([^']+)',\s*SOURCE_LOG_POS=(\d+);") {
                $point = Get-VfLogPosition $Matches[1] ([long]$Matches[2])
                break
            }
        }
    } finally { $reader.Dispose() }
    if (!$point) { throw 'MySQL dump has no snapshot coordinate.' }
    [ordered]@{ project=$Project; database=$db; sourceUuid=$uuid; serverId=$serverId; start=$point;
        sha256=(Get-VfLogHash $dump); exportedAt=[datetime]::UtcNow } |
        ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $info -Encoding utf8NoBOM
    return [pscustomobject]@{ run=$Run; action=$Action; start=$point.name; offset=$point.offset }
}
$infoHash = Get-VfLogHash $info
$meta = Get-Content -Raw -LiteralPath $info | ConvertFrom-Json
if ($meta.database -cne 'voucherflow' -or $meta.sha256 -cne (Get-VfLogHash $dump)) {
    throw 'Snapshot mismatch.'
}
$first = Get-VfLogPosition $meta.start.name $meta.start.offset
function Assert-VfLogDirectory([string]$Path) {
    $item = Get-Item -LiteralPath $Path -Force
    if (!$item.PSIsContainer -or ($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
        throw 'Expected a regular archive directory inside this project.'
    }
}
function Get-VfPointId($Position) {
    '{0:D6}-{1:D10}' -f $Position.number,$Position.offset
}

# 归档、离线核验和还原使用同一套检查。位点目录名必须与清单及实际末段长度相符。
function Read-VfLogPoint([string]$Location, [string]$PointId) {
    Assert-VfLogDirectory $Location
    $archive = Join-Path $Location 'archive'
    $manifest = Join-Path $Location 'manifest.json'
    Assert-VfLogDirectory $archive
    $null = Get-VfLogHash $manifest
    $log = Get-Content -LiteralPath $manifest -Raw | ConvertFrom-Json
    $last = Get-VfLogPosition $log.end.name $log.end.offset
    if (($PointId -and ($PointId -cne (Get-VfPointId $last) -or @(Get-ChildItem -LiteralPath $Location -Force).Count -ne 2)) -or
        $log.snapshot -cne $infoHash -or $first.prefix -cne $last.prefix -or
        $last.number -lt $first.number -or ($last.number -eq $first.number -and $last.offset -lt $first.offset) -or
        $log.sums.Count -ne ($last.number-$first.number+1) -or
        @(Get-ChildItem -LiteralPath $archive -Force).Count -ne $log.sums.Count+1) {
        throw 'Incomplete log archive or snapshot mismatch.'
    }
    $sumsFile = Join-Path $archive 'checksums.sha256'
    $null = Get-VfLogHash $sumsFile
    $lines = @(Get-Content -LiteralPath $sumsFile)
    if ($lines.Count -ne $log.sums.Count) { throw 'Archive inventory mismatch.' }
    for ($i=0; $i -lt $lines.Count; $i++) {
        $file = '{0}.{1:D6}' -f $first.prefix,($first.number+$i)
        $path = Join-Path $archive $file
        if ($lines[$i] -cne $log.sums[$i] -or $lines[$i] -cne "$(Get-VfLogHash $path)  $file") {
            throw "Archive checksum mismatch for $file"
        }
        $length = (Get-Item -LiteralPath $path).Length
        if (($i -eq 0 -and $length -lt $first.offset) -or ($i -eq $lines.Count-1 -and $length -ne $last.offset)) {
            throw 'Archive length does not match source positions.'
        }
    }
    [pscustomobject]@{ archive=$archive; last=$last; segments=$lines.Count; archivedAt=$log.archivedAt }
}

# 同一活动文件可能在两次采样之间封口。比较已封存区间，忽略 MySQL 关闭文件时清除的
# FORMAT_DESCRIPTION_EVENT 头 LOG_EVENT_BINLOG_IN_USE_F 标志，其他字节均须一致。
function Get-VfLogPrefix([string]$Path, [long]$Bytes) {
    $inputFile = [IO.File]::OpenRead($Path)
    $hash = [Security.Cryptography.IncrementalHash]::CreateHash([Security.Cryptography.HashAlgorithmName]::SHA256)
    try {
        $buffer = [byte[]]::new(65536)
        $position = 0L
        while ($position -lt $Bytes) {
            $count = $inputFile.Read($buffer,0,[int][Math]::Min($Bytes-$position,65536L))
            if (!$count) { throw 'Log file shorter than previous checkpoint.' }
            if ($position -le 21 -and $position+$count -gt 21) {
                $buffer[21-$position] = $buffer[21-$position] -band 254
            }
            $hash.AppendData($buffer,0,$count)
            $position += $count
        }
        [Convert]::ToHexString($hash.GetHashAndReset())
    } finally {
        $hash.Dispose()
        $inputFile.Dispose()
    }
}

function Write-VfLogPoint([string]$Location, $End, $Previous, [datetime]$ObservedAt) {
    $archive = Join-Path $Location 'archive'
    $manifest = Join-Path $Location 'manifest.json'
    if ((Test-Path -LiteralPath $archive) -or (Test-Path -LiteralPath $manifest)) { throw 'Refusing to overwrite an archive.' }
    $null = New-Item -ItemType Directory -Path $archive
    $sums = foreach ($n in $first.number..$End.number) {
        $file = '{0}.{1:D6}' -f $first.prefix,$n
        $path = Join-Path $archive $file
        if ($Previous -and $n -lt $Previous.last.number) {
            # 已核验的封口段从本地复用，允许源端按保留策略清理老段。每个位点可独立移交。
            [IO.File]::Copy((Join-Path $Previous.archive $file),$path)
        } else {
            $bytes = if ($n -eq $End.number) { $End.offset } else {
                [long](Invoke-VfLogDocker @('exec',$source,'stat','-c','%s',"/var/lib/mysql/$file"))
            }
            Export-VfSourceFile $path @('exec head -c "$1" "/var/lib/mysql/$2"','sh',"$bytes",$file)
            if ((Get-Item -LiteralPath $path).Length -ne $bytes) { throw "Truncated binlog $file" }
            if ($Previous -and $n -eq $Previous.last.number) {
                $oldPath = Join-Path $Previous.archive $file
                $prefixBytes = $Previous.last.offset
                if ((Get-VfLogPrefix $oldPath $prefixBytes) -cne (Get-VfLogPrefix $path $prefixBytes)) {
                    throw 'Source log history has changed since the previous checkpoint.'
                }
            }
        }
        "$(Get-VfLogHash $path)  $file"
    }
    # 同一份清单直接交给 Linux 容器校验，避免宿主的 CRLF 变成文件名的一部分。
    [IO.File]::WriteAllText((Join-Path $archive 'checksums.sha256'), ($sums -join "`n") + "`n", [Text.Encoding]::ASCII)
    [ordered]@{ snapshot=$infoHash; end=$End; sums=@($sums); observedAt=$ObservedAt; archivedAt=[datetime]::UtcNow } |
        ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $manifest -Encoding utf8NoBOM
}

function Invoke-VfLogCapture {
    # 每轮重新解析源容器，并校验数据源身份，容器重启不要求重建快照。
    $source,$db,$uuid,$serverId = Get-VfLogSource
    if ($meta.sourceUuid -ne $uuid -or $meta.serverId -ne $serverId -or $meta.project -ne $Project) {
        throw 'Snapshot and archive must belong to the same source.'
    }
    $previousPoint = $null
    $floor = $first
    if ($Action -eq 'AutoArchive') {
        if ($infoHash -cne (Get-VfLogHash $info) -or $meta.sha256 -cne (Get-VfLogHash $dump)) { throw 'Snapshot changed.' }
        Assert-VfLogDirectory $points
        $latest = Get-ChildItem -LiteralPath $points -Force | Sort-Object Name -Descending | Select-Object -First 1
        if ($latest) {
            if ($latest.Name -cnotmatch '^[0-9]{6}-[0-9]{10}$') { throw 'Unexpected checkpoint directory.' }
            $previousPoint = Read-VfLogPoint $latest.FullName $latest.Name
            $floor = $previousPoint.last
        }
    }
    # 截止位点在复制文件之前取得。用读取前的时刻保守估计可恢复范围，不把慢传输误算成新数据。
    $observedAt = [datetime]::UtcNow
    $endFile,$endOffset,$null = Get-VfSourceRow 'SHOW BINARY LOG STATUS'
    $end = Get-VfLogPosition $endFile $endOffset
    if ($end.prefix -cne $floor.prefix -or $end.number -lt $floor.number -or
        ($end.number -eq $floor.number -and $end.offset -lt $floor.offset)) { throw 'Source position regressed.' }

    if ($Action -eq 'Archive') {
        Write-VfLogPoint $dir $end $null $observedAt
        $sealed = Read-VfLogPoint $dir
        return [pscustomobject]@{ run=$Run; action=$Action; end=$end.name; offset=$end.offset; segments=$sealed.segments }
    }
    $pointId = Get-VfPointId $end
    if ($previousPoint -and $latest.Name -ceq $pointId) {
        $sealed = $previousPoint
        $state = 'UNCHANGED'
    } else {
        # 暂存与发布在同一卷；中断遗留的暂存目录不参与选择，也不覆盖历史归档。
        $stageName = '.pending-' + [guid]::NewGuid().ToString('N')
        $stage = Join-Path $dir $stageName
        $null = New-Item -ItemType Directory -Path $stage
        try {
            Write-VfLogPoint $stage $end $previousPoint $observedAt
            $sealed = Read-VfLogPoint $stage $pointId
            [IO.Directory]::Move($stage,(Join-Path $points $pointId))
            $state = 'ARCHIVED'
        } finally {
            if (Test-Path -LiteralPath $stage) {
                $item = Get-Item -LiteralPath $stage -Force
                if ($item.Parent.FullName -ne $dir -or $item.Name -cne $stageName -or
                    ($item.Attributes -band [IO.FileAttributes]::ReparsePoint) -or
                    @(Get-ChildItem -LiteralPath $stage -Recurse -Force -Attributes ReparsePoint).Count) {
                    throw 'Unexpected staging path.'
                }
                Remove-Item -LiteralPath $stage -Recurse -Force
            }
        }
    }
    $result = [pscustomobject]@{ run=$Run; action=$Action; checkpoint=$pointId; state=$state; end=$end.name
        offset=$end.offset; segments=$sealed.segments; observedAt=$observedAt; archivedAt=$sealed.archivedAt
        checkedAt=[datetime]::UtcNow; offsite=$null }
    if ($OnCheckpoint) {
        # 先发布，再移交。未成功移交时下轮仍可交付相同位点，不需要人为制造新写入。
        try { $result.offsite = & $OnCheckpoint $Run $pointId }
        catch { $result.state = 'DELIVERY_FAILED' }
    }
    $result.checkedAt = [datetime]::UtcNow
    $result
}

if ($Action -eq 'Archive') { return Invoke-VfLogCapture }
if ($Action -eq 'AutoArchive') {
    # 锁持有到整个轮询进程退出；锁文件可以保留，异常退出后由系统释放句柄。
    $lockPath = Join-Path $dir 'auto.lock'
    if ((Test-Path -LiteralPath $lockPath) -and ((Get-Item -LiteralPath $lockPath -Force).Attributes -band [IO.FileAttributes]::ReparsePoint)) {
        throw 'Unexpected archive lock path.'
    }
    try { $handle = [IO.File]::Open($lockPath,'OpenOrCreate','ReadWrite','None') }
    catch { throw 'Cannot acquire archive lock. Check for an active writer.' }
    try {
        if (!(Test-Path -LiteralPath $points)) { $null = New-Item -ItemType Directory -Path $points }
        for ($round=1; ; $round++) {
            try { $capture = Invoke-VfLogCapture }
            catch {
                $failed = [pscustomobject]@{ run=$Run; action=$Action; state='FAILED'; checkedAt=[datetime]::UtcNow }
                & (Join-Path $PSScriptRoot 'backup-policy.ps1') -Record $failed
                if ($Cycles -gt 0) { throw }
                Write-Warning "Archive run $Run failed. $($_.Exception.Message)"
                $capture = $failed
            }
            if ($capture.state -ne 'FAILED') {
                & (Join-Path $PSScriptRoot 'backup-policy.ps1') -Record $capture
            }
            if ($capture.state -eq 'DELIVERY_FAILED') {
                $message = "Local checkpoint $($capture.checkpoint) is valid, but delivery failed."
                if ($Cycles -gt 0) { throw $message }
                Write-Warning $message
            }
            $capture
            if ($Cycles -gt 0 -and $round -ge $Cycles) { break }
            Start-Sleep -Seconds $IntervalSeconds
        }
    } finally { $handle.Dispose() }
    return
}

$location = $dir
if ($Checkpoint) {
    Assert-VfLogDirectory $points
    $location = Join-Path $points $Checkpoint
}
$verified = Read-VfLogPoint $location $Checkpoint
$last = $verified.last
$archive = $verified.archive
if ($Action -eq 'Verify') {
    return [pscustomobject]@{ run=$Run; action=$Action; state='VERIFIED'; checkpoint=$Checkpoint
        end=$last.name; offset=$last.offset; segments=$verified.segments; archivedAt=$verified.archivedAt }
}

$image = 'mysql:8.4@sha256:a81d043930e51745522bd5c430961cf8286f0a23f0a9a2a6e0108f7ea71b0902'
$name = "vf-sql-$Run-" + [guid]::NewGuid().ToString('N').Substring(0,10)
$id = $null
$ready = $false
$previous = $env:MYSQL_ROOT_PASSWORD
try {
    $env:MYSQL_ROOT_PASSWORD = [guid]::NewGuid().ToString('N')
    $serverId = if ($meta.serverId -eq 2147483645) { 2147483644 } else { 2147483645 }
    $id = Invoke-VfLogDocker @('run','--pull=never','--rm','-d','--name',$name,'--network','none',
        '--label',"voucherflow.log-restore=$Run",'-e','MYSQL_ROOT_PASSWORD','-e','MYSQL_DATABASE=voucherflow',
        '-e','VF_BINLOG_RESTORE=isolated',$image,"--server-id=$serverId",'--default-time-zone=+00:00',
        '--skip-replica-start','--character-set-server=utf8mb4')
    if ($id -notmatch '^[a-f0-9]{64}$') { throw 'No isolated container ID.' }
    $deadline = [datetime]::UtcNow.AddSeconds(90)
    do {
        $null = docker exec $id sh -ec 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -h127.0.0.1 -uroot -N -D voucherflow -e "SELECT 1"' 2>$null
        if ($LASTEXITCODE -eq 0) { break }
        if ([datetime]::UtcNow -ge $deadline) { throw 'Isolated MySQL did not become ready.' }
        Start-Sleep -Milliseconds 750
    } while ($true)
    Invoke-VfLogDocker @('cp',$dump,"${id}:/tmp/snapshot.sql")
    Invoke-VfLogDocker @('cp',$archive,"${id}:/tmp/logs")
    Invoke-VfLogDocker @('cp',(Join-Path $PSScriptRoot 'replay-binlog.sh'),"${id}:/tmp/replay-binlog.sh")
    Invoke-VfLogDocker @('exec',$id,'sh','-ec',
        'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql --binary-mode --local-infile=0 -uroot -D voucherflow < /tmp/snapshot.sql')
    $result = Invoke-VfLogDocker @('exec',$id,'bash','/tmp/replay-binlog.sh','/tmp/logs',
        $first.name,"$($first.offset)",$last.name,"$($last.offset)",'voucherflow')
    if ($result -notcontains 'VF_BINLOG_REPLAY=OK') { throw 'Replay was not confirmed.' }
    $history = Invoke-VfLogDocker @('exec',$id,'sh','-ec',
        'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -N -D voucherflow -e "SELECT COUNT(*),SUM(success=0) FROM flyway_schema_history"')
    if ($history -notmatch '^[1-9]\d*\s+0$') { throw 'Check the restored Flyway history.' }
    $ready = $true
    [pscustomobject]@{ run=$Run; action=$Action; container=$name; state='AWAITING_RECONCILIATION'
        checkpoint=$Checkpoint; end=$last.name; offset=$last.offset; segments=$verified.segments }
} finally {
    $env:MYSQL_ROOT_PASSWORD = $previous
    # --rm 只清理本次创建的失败目标。成功后保留独立实例供人工核账。
    if (!$ready -and $id -match '^[a-f0-9]{64}$') { $null = Invoke-VfLogDocker @('stop','-t','10',$id) }
}
