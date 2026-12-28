#Requires -Version 7.2
# 自动归档写入最近一次心跳，异地回读成功后单独记录每个位点的回执。
# 检查按从旧到新的轮次评估，最后一轮为当前源。只生成本地候选清单，不执行删除。
[CmdletBinding(DefaultParameterSetName='Review')]
param(
    [Parameter(Mandatory,ParameterSetName='Record')]$Record,
    [Parameter(Mandatory,ParameterSetName='Receipt')]$Receipt,
    [Parameter(Mandatory,ParameterSetName='Review')][string[]]$Runs,
    [Parameter(ParameterSetName='Review')][datetimeoffset]$NowUtc = [datetimeoffset]::UtcNow,
    [Parameter(ParameterSetName='Review')][ValidateRange(1,86400)][int]$IntervalSeconds = 60,
    [Parameter(ParameterSetName='Review')][ValidateRange(1,31536000)][int]$MaxLagSeconds = 180,
    [Parameter(ParameterSetName='Review')][ValidateRange(1,87600)][int]$KeepHours = 24,
    [Parameter(ParameterSetName='Review')][ValidateRange(1,3650)][int]$DailyDays = 7
)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot '../lib/project-runtime.ps1')
$root = Get-VfProjectRoot
$pointPattern = '^[0-9]{6}-[0-9]{10}$'

function Assert-PolicyItem([string]$Path,[bool]$Directory) {
    $item = Get-Item -LiteralPath $Path -Force
    if ($item.PSIsContainer -ne $Directory -or ($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
        throw 'Unexpected archive entry or link.'
    }
}
function Get-PolicyDirectory([string]$Id) {
    if ($Id -cnotmatch '^[a-z0-9][a-z0-9-]{0,30}$') { throw 'Invalid backup run.' }
    $path = $root
    foreach ($part in '.local','recovery',$Id,'sql-log') {
        $path = Join-Path $path $part
        Assert-PolicyItem $path $true
    }
    $path
}
function Read-PolicyJson([string]$Path) {
    Assert-PolicyItem $Path $false
    Get-Content -LiteralPath $Path -Raw | ConvertFrom-Json
}
function Write-PolicyJson([string]$Path,$Value) {
    if (Test-Path -LiteralPath $Path) { Assert-PolicyItem $Path $false }
    $tmp = "$Path.$([guid]::NewGuid().ToString('N')).tmp"
    try {
        $Value | ConvertTo-Json -Compress | Out-File -LiteralPath $tmp -NoClobber -Encoding utf8NoBOM
        [IO.File]::Move($tmp,$Path,$true)
    } finally {
        if (Test-Path -LiteralPath $tmp) {
            Assert-PolicyItem $tmp $false
            Remove-Item -LiteralPath $tmp
        }
    }
}
function Get-PolicyManifestHash([string]$Directory,[string]$Id) {
    if ($Id -cnotmatch $pointPattern) { throw 'Invalid checkpoint.' }
    $points = Join-Path $Directory 'checkpoints'
    Assert-PolicyItem $points $true
    $entry = Join-Path $points $Id
    Assert-PolicyItem $entry $true
    $path = Join-Path $entry 'manifest.json'
    Assert-PolicyItem $path $false
    (Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash
}
function Get-PolicyTime($Value) {
    if (!$Value) { throw 'Missing backup timestamp.' }
    ([datetimeoffset]$Value).ToUniversalTime()
}

if ($PSCmdlet.ParameterSetName -eq 'Receipt') {
    $dir = Get-PolicyDirectory $Receipt.run
    $hash = Get-PolicyManifestHash $dir $Receipt.checkpoint
    if ($Receipt.action -cne 'Publish' -or $Receipt.keyVersion -cnotmatch '^[A-Za-z0-9._-]{1,64}$') {
        throw 'Expected a verified publication with a key version.'
    }
    $receipts = Join-Path $dir 'receipts'
    if (!(Test-Path -LiteralPath $receipts)) { $null = New-Item -ItemType Directory -Path $receipts }
    Assert-PolicyItem $receipts $true
    Write-PolicyJson (Join-Path $receipts "$($Receipt.checkpoint).json") ([ordered]@{
        run=$Receipt.run; checkpoint=$Receipt.checkpoint; manifestSha256=$hash
        verifiedAt=[datetimeoffset]::UtcNow; keyVersion=$Receipt.keyVersion
    })
    return
}
if ($PSCmdlet.ParameterSetName -eq 'Record') {
    $dir = Get-PolicyDirectory $Record.run
    if ($Record.state -cnotin 'ARCHIVED','UNCHANGED','DELIVERY_FAILED','FAILED' -or
        ($Record.state -ne 'FAILED' -and $Record.checkpoint -cnotmatch $pointPattern)) {
        throw 'Invalid backup heartbeat.'
    }
    Write-PolicyJson (Join-Path $dir 'heartbeat.json') ([ordered]@{
        run=$Record.run; state=$Record.state; checkedAt=(Get-PolicyTime $Record.checkedAt)
        checkpoint=$Record.checkpoint; observedAt=$Record.observedAt
    })
    return
}

$now = $NowUtc.ToUniversalTime()
$alerts = [Collections.Generic.HashSet[string]]::new()
$points = [Collections.Generic.List[object]]::new()
$invalid = [Collections.Generic.List[string]]::new()
$source = $null
$latestLocal = $null
$latestOffsite = $null
$heartbeatAge = $null
$active = $Runs[-1]
if (@($Runs | Sort-Object -Unique).Count -ne $Runs.Count) { throw 'Repeated backup run.' }
foreach ($id in $Runs) {
    try {
        $dir = Get-PolicyDirectory $id
        $meta = Read-PolicyJson (Join-Path $dir 'snapshot.json')
        $identity = "$($meta.project)/$($meta.database)/$($meta.sourceUuid)/$($meta.serverId)/$($meta.start.prefix)"
        if (!$meta.sourceUuid -or ($source -and $source -cne $identity)) { throw 'Mixed backup sources.' }
        $source = $identity
        $checkpoints = Join-Path $dir 'checkpoints'
        Assert-PolicyItem $checkpoints $true
        $entries = @(Get-ChildItem -LiteralPath $checkpoints -Force | Sort-Object Name)
        if (!$entries.Count) { throw 'No published checkpoints.' }
        $receipts = Join-Path $dir 'receipts'
        if (Test-Path -LiteralPath $receipts) { Assert-PolicyItem $receipts $true }
    } catch {
        $null = $alerts.Add('INVALID_RUN')
        $invalid.Add($id)
        continue
    }
    foreach ($entry in $entries) {
        $point = $entry.Name
        try {
            $hash = Get-PolicyManifestHash $dir $point
            $verified = & (Join-Path $PSScriptRoot 'sql-log-recovery.ps1') -Action Verify -Run $id -Checkpoint $point
            if ($verified.state -cne 'VERIFIED') { throw 'Unverified checkpoint.' }
            $manifest = Read-PolicyJson (Join-Path $entry.FullName 'manifest.json')
            $archived = Get-PolicyTime $manifest.archivedAt
            $observed = if ($manifest.observedAt) { Get-PolicyTime $manifest.observedAt } else { $archived }
            if ($observed -gt $archived -or $archived -gt $now -or
                ($latestLocal -and ($point -clt $latestLocal.checkpoint -or $archived -lt $latestLocal.archivedAt))) {
                throw 'Source position or clock regressed.'
            }
            $row = [pscustomobject]@{ run=$id; checkpoint=$point; observedAt=$observed; archivedAt=$archived
                verifiedAt=$null; keyVersion=$null; lastInRun=($point -ceq $entries[-1].Name) }
            $points.Add($row)
            $latestLocal = $row
            $proof = Join-Path $receipts "$point.json"
            if (Test-Path -LiteralPath $proof) {
                $copy = Read-PolicyJson $proof
                $at = Get-PolicyTime $copy.verifiedAt
                if ($copy.run -cne $id -or $copy.checkpoint -cne $point -or $copy.manifestSha256 -cne $hash -or
                    $copy.keyVersion -cnotmatch '^[A-Za-z0-9._-]{1,64}$' -or $at -lt $archived -or $at -gt $now) {
                    throw 'Invalid delivery proof.'
                }
                $row.verifiedAt = $at
                $row.keyVersion = $copy.keyVersion
                $latestOffsite = $row
            }
        } catch {
            $null = $alerts.Add('INVALID_CHECKPOINT')
            $invalid.Add("$id/$point")
        }
    }
}

# 无写入时，成功采样的源位点仍可证明原备份覆盖到了本次观测。不能用文件修改时间代替。
try {
    $beat = Read-PolicyJson (Join-Path (Get-PolicyDirectory $active) 'heartbeat.json')
    $checked = Get-PolicyTime $beat.checkedAt
    if ($beat.run -cne $active -or $checked -gt $now) { throw 'Invalid heartbeat.' }
    $heartbeatAge = [math]::Floor(($now-$checked).TotalSeconds)
    if ($heartbeatAge -ge 2*$IntervalSeconds) { $null = $alerts.Add('STALE_HEARTBEAT') }
    if ($beat.state -ceq 'FAILED') { $null = $alerts.Add('ARCHIVE_FAILED') }
    elseif ($beat.state -cin 'ARCHIVED','UNCHANGED','DELIVERY_FAILED') {
        if ($beat.state -ceq 'DELIVERY_FAILED') { $null = $alerts.Add('DELIVERY_FAILED') }
        if ($latestLocal.run -cne $active -or $latestLocal.checkpoint -cne $beat.checkpoint) {
            $null = $alerts.Add('CHECKPOINT_MISMATCH')
        } elseif ($beat.observedAt) {
            $seen = Get-PolicyTime $beat.observedAt
            if ($seen -gt $checked -or $seen -lt $latestLocal.observedAt) { throw 'Invalid source observation.' }
            $latestLocal.observedAt = $seen
        }
    } else { throw 'Unknown heartbeat state.' }
} catch { $null = $alerts.Add('NO_HEARTBEAT') }

$localAge = $null
$offsiteAge = $null
if ($latestLocal) {
    $localAge = [math]::Floor(($now-$latestLocal.observedAt).TotalSeconds)
    if ($localAge -gt $MaxLagSeconds) { $null = $alerts.Add('LOCAL_OVERDUE') }
}
if ($latestOffsite) {
    $offsiteAge = [math]::Floor(($now-$latestOffsite.observedAt).TotalSeconds)
    if ($latestOffsite.run -cne $active -or $latestOffsite.checkpoint -cne $latestLocal.checkpoint) {
        $null = $alerts.Add('OFFSITE_LAG')
    }
    if ($offsiteAge -gt $MaxLagSeconds) { $null = $alerts.Add('OFFSITE_OVERDUE') }
    if (($now-$latestOffsite.verifiedAt).TotalSeconds -gt $MaxLagSeconds) { $null = $alerts.Add('OFFSITE_UNCHECKED') }
} else { $null = $alerts.Add('NO_OFFSITE') }

$kept = [Collections.Generic.List[object]]::new()
$candidates = [Collections.Generic.List[object]]::new()
$days = @{}
for ($i=$points.Count-1; $i -ge 0; $i--) {
    $row = $points[$i]
    $date = $row.archivedAt.UtcDateTime.Date
    $daily = $date -gt $now.UtcDateTime.Date.AddDays(-$DailyDays) -and !$days.ContainsKey($date)
    if ($row.verifiedAt) { $days[$date] = $true }
    $reason = if (!$row.verifiedAt) { 'UNVERIFIED' }
              elseif ($row.lastInRun) { 'LAST_IN_RUN' }
              elseif ($row.archivedAt -ge $now.AddHours(-$KeepHours)) { 'RECENT' }
              elseif ($daily) { 'DAILY' }
              elseif ($alerts.Count) { 'HOLD' }
              # 历史回执只证明当时可读。先按原位点再次 Publish，回读成功后才建议回收。
              elseif (($now-$row.verifiedAt).TotalSeconds -gt $MaxLagSeconds) { 'RECHECK' }
              else { 'EXPIRED' }
    $decision = [pscustomobject]@{run=$row.run; checkpoint=$row.checkpoint; reason=$reason}
    if ($reason -eq 'EXPIRED') { $candidates.Add($decision) } else { $kept.Add($decision) }
}
[pscustomobject]@{
    state=if ($alerts.Count) { 'ALERT' } else { 'HEALTHY' }
    alerts=@($alerts | Sort-Object); invalid=@($invalid); heartbeatAgeSeconds=$heartbeatAge
    localAgeSeconds=$localAge; offsiteAgeSeconds=$offsiteAge
    latestLocal=$latestLocal; latestOffsite=$latestOffsite
    retentionBlocked=[bool]$alerts.Count; kept=@($kept); candidates=@($candidates)
}
