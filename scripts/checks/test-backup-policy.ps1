#Requires -Version 7.2
# 固定 UTC 时钟与合成文件，所有归档都在脚本本次创建的临时项目内。
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot '../lib/project-runtime.ps1')
$project = Get-VfProjectRoot
$name = 'policy-check-' + [guid]::NewGuid().ToString('N')
$fixture = New-Item -ItemType Directory -Path (Join-Path $project $name)
$recovery = Join-Path $fixture.FullName '.local/recovery'
$tool = Join-Path $fixture.FullName 'scripts/recovery/backup-policy.ps1'
$now = [datetimeoffset]'2026-01-10T12:00:00Z'
$oneDay = 86400

function Get-FixtureDigest([string]$Path) {
    (Get-FileHash -LiteralPath $Path -Algorithm SHA256).Hash.ToLowerInvariant()
}
function New-PolicySnapshot([string]$Id,[int]$Start) {
    $dir = Join-Path $recovery "$Id/sql-log"
    $null = New-Item -ItemType Directory -Path (Join-Path $dir 'checkpoints')
    $dump = Join-Path $dir 'snapshot.sql'
    "fixture $Id" | Set-Content -LiteralPath $dump
    @{ project='fixture'; sourceUuid='test-source'; serverId=1; database='voucherflow'
        start=@{name='binlog.000001'; prefix='binlog'; number=1; offset=$Start}
        sha256=(Get-FixtureDigest $dump) } | ConvertTo-Json -Depth 4 |
        Set-Content -LiteralPath (Join-Path $dir 'snapshot.json')
}
function New-PolicyPoint([string]$Id,[int]$Offset,[int]$Age) {
    $dir = Join-Path $recovery "$Id/sql-log"
    $checkpoint = '000001-{0:D10}' -f $Offset
    $point = Join-Path $dir "checkpoints/$checkpoint"
    $archive = New-Item -ItemType Directory -Path (Join-Path $point 'archive')
    $log = Join-Path $archive.FullName 'binlog.000001'
    [IO.File]::WriteAllBytes($log,[byte[]]::new($Offset))
    $sum = "$(Get-FixtureDigest $log)  binlog.000001"
    $sum | Set-Content -LiteralPath (Join-Path $archive.FullName 'checksums.sha256')
    @{snapshot=(Get-FixtureDigest (Join-Path $dir 'snapshot.json'))
        end=@{name='binlog.000001';offset=$Offset}; sums=@($sum)
        observedAt=$now.AddSeconds(-$Age-2); archivedAt=$now.AddSeconds(-$Age)} |
        ConvertTo-Json -Depth 4 | Set-Content -LiteralPath (Join-Path $point 'manifest.json')
    $checkpoint
}
function Confirm-PolicyPoint([string]$Id,[string]$Point,[int]$Age) {
    & $tool -Receipt @{run=$Id; action='Publish'; checkpoint=$Point; keyVersion='test-v1'}
    $path = Join-Path $recovery "$Id/sql-log/receipts/$Point.json"
    $proof = Get-Content -LiteralPath $path -Raw | ConvertFrom-Json
    # 只回拨夹具中的签收时间，无需调整系统时钟。
    $proof.verifiedAt = $now.AddSeconds(-$Age)
    $proof | ConvertTo-Json | Set-Content -LiteralPath $path
}
function Write-PolicySample([string]$State,[string]$Point) {
    & $tool -Record @{run='current'; state=$State; checkpoint=$Point; checkedAt=$now; observedAt=$now.AddSeconds(-4)}
}
function Test-PolicyHold([string]$Alert,[int]$After = 0) {
    $report = & $tool -Runs previous,current -NowUtc $now.AddSeconds($After)
    if ($report.state -ne 'ALERT' -or $Alert -notin $report.alerts -or !$report.retentionBlocked -or $report.candidates.Count) {
        throw "Missing retention protection for $Alert."
    }
}

try {
    foreach ($marker in 'pom.xml','compose.yaml') {
        $null = New-Item -ItemType File -Path (Join-Path $fixture.FullName $marker)
    }
    $lib = New-Item -ItemType Directory -Path (Join-Path $fixture.FullName 'scripts/lib')
    Copy-Item -LiteralPath (Join-Path $project 'scripts/lib/project-runtime.ps1') -Destination $lib.FullName
    $scripts = New-Item -ItemType Directory -Path (Join-Path $fixture.FullName 'scripts/recovery')
    foreach ($script in 'backup-policy.ps1','sql-log-recovery.ps1') {
        Copy-Item -LiteralPath (Join-Path $project 'scripts/recovery' $script) -Destination $scripts.FullName
    }
    New-PolicySnapshot previous 4
    New-PolicySnapshot current 15
    $old = New-PolicyPoint previous 11 (10*$oneDay)
    $missing = New-PolicyPoint previous 12 (8*$oneDay)
    $extra = New-PolicyPoint previous 13 (3*$oneDay+3600)
    $daily = New-PolicyPoint previous 14 (3*$oneDay)
    $last = New-PolicyPoint previous 15 (2*$oneDay)
    $recent = New-PolicyPoint current 16 7200
    $latest = New-PolicyPoint current 17 3600
    Test-PolicyHold 'NO_HEARTBEAT'
    Write-PolicySample 'UNCHANGED' $latest
    Test-PolicyHold 'NO_OFFSITE'
    foreach ($point in $old,$extra,$daily,$last) { Confirm-PolicyPoint previous $point (2*$oneDay-10) }
    Confirm-PolicyPoint current $recent 7190
    Test-PolicyHold 'OFFSITE_LAG'
    Test-PolicyHold 'OFFSITE_OVERDUE'
    Write-PolicySample 'DELIVERY_FAILED' $latest
    Test-PolicyHold 'DELIVERY_FAILED'
    Write-PolicySample 'FAILED' ''
    Test-PolicyHold 'ARCHIVE_FAILED'
    Write-PolicySample 'UNCHANGED' $recent
    Test-PolicyHold 'CHECKPOINT_MISMATCH'
    Write-PolicySample 'UNCHANGED' $latest
    Confirm-PolicyPoint current $latest 3500
    Test-PolicyHold 'OFFSITE_UNCHECKED'
    Confirm-PolicyPoint current $latest 2
    Test-PolicyHold 'STALE_HEARTBEAT' 120
    $history = & $tool -Runs previous,current -NowUtc $now
    $stale = @($history.kept | Where-Object reason -eq 'RECHECK')
    if ($history.candidates.Count -or $stale.Count -ne 2 -or $old -notin $stale.checkpoint -or
        $extra -notin $stale.checkpoint) { throw 'Old delivery proof allowed expiry without revalidation.' }
    foreach ($point in $old,$extra) { Confirm-PolicyPoint previous $point 2 }
    $fresh = & $tool -Runs previous,current -NowUtc $now
    if ($fresh.state -ne 'HEALTHY' -or $fresh.retentionBlocked -or $fresh.localAgeSeconds -ne 4 -or
        $fresh.offsiteAgeSeconds -ne 4 -or $fresh.heartbeatAgeSeconds -ne 0 -or
        $fresh.latestOffsite.checkpoint -ne $latest -or $fresh.latestOffsite.keyVersion -ne 'test-v1') {
        throw 'Idle source incorrectly classified or heartbeat age not measured from source.'
    }
    foreach ($expected in @{checkpoint=$missing;reason='UNVERIFIED'},@{checkpoint=$daily;reason='DAILY'},
        @{checkpoint=$last;reason='LAST_IN_RUN'},@{checkpoint=$latest;reason='LAST_IN_RUN'},@{checkpoint=$recent;reason='RECENT'}) {
        $found = @($fresh.kept | Where-Object { $_.checkpoint -eq $expected.checkpoint -and $_.reason -eq $expected.reason })
        if ($found.Count -ne 1) { throw "Failed to protect $($expected.reason) checkpoint." }
    }
    if ($fresh.kept.Count -ne 5 -or $fresh.candidates.Count -ne 2 -or $old -notin $fresh.candidates.checkpoint -or
        $extra -notin $fresh.candidates.checkpoint) { throw 'Unexpected expiry plan.' }
    $proof = Join-Path $recovery "current/sql-log/receipts/$latest.json"
    $saved = [IO.File]::ReadAllBytes($proof)
    $copy = Get-Content -LiteralPath $proof -Raw | ConvertFrom-Json
    $copy.manifestSha256 = 'wrong'
    $copy | ConvertTo-Json | Set-Content -LiteralPath $proof
    Test-PolicyHold 'INVALID_CHECKPOINT'
    [IO.File]::WriteAllBytes($proof,$saved)
    $segment = Join-Path $recovery "current/sql-log/checkpoints/$latest/archive/binlog.000001"
    [IO.File]::WriteAllBytes($segment,[byte[]]::new(16))
    Test-PolicyHold 'INVALID_CHECKPOINT'
    [IO.File]::WriteAllBytes($segment,[byte[]]::new(17))

    # 只有本次夹具的两条合成过期记录允许实际移除。正式脚本无删除选项。
    $plan = & $tool -Runs previous,current -NowUtc $now
    if ($plan.state -ne 'HEALTHY' -or $plan.candidates.Count -ne 2) { throw 'Unexpected hold after repair.' }
    foreach ($candidate in $plan.candidates) {
        if ($candidate.run -cne 'previous' -or $candidate.checkpoint -cnotin $old,$extra) { throw 'Unsafe expiry.' }
        $path = Join-Path $recovery "previous/sql-log/checkpoints/$($candidate.checkpoint)"
        $target = Get-Item -LiteralPath $path -Force
        if ($target.FullName -ne $path -or !$path.StartsWith($fixture.FullName + [IO.Path]::DirectorySeparatorChar) -or
            @(Get-ChildItem -LiteralPath $fixture.FullName -Recurse -Force -Attributes ReparsePoint).Count) {
            throw 'Unsafe fixture location.'
        }
        Remove-Item -LiteralPath $target.FullName -Recurse -Force
    }
    $after = & $tool -Runs previous,current -NowUtc $now
    if ($after.state -ne 'HEALTHY' -or $after.kept.Count -ne 5 -or $after.candidates.Count -or
        $after.latestOffsite.checkpoint -ne $latest) { throw 'Retained points did not verify after expiry.' }
    [pscustomobject]@{
        result='PASS'; runs=2; checkpoints=7; kept=5; expiredInFixture=2; verifiedAfterExpiry=5
        missingReceiptKept=$true; dailyKept=$true; priorRunKept=$true; noHeartbeatBlocked=$true
        heldUntilReverified=$stale.Count
        staleHeartbeatAtSeconds=120; idleSourceAgeSeconds=$fresh.offsiteAgeSeconds
        damagedSegmentBlocked=$true; wrongReceiptBlocked=$true; deliveryLagBlocked=$true
        archiveFailureBlocked=$true; deliveryFailureBlocked=$true; staleReceiptBlocked=$true
    }
} finally {
    if ($fixture.Parent.FullName -ne $project -or $fixture.Name -cnotmatch '^policy-check-[a-f0-9]{32}$' -or
        $fixture.FullName -ne (Join-Path $project $name) -or
        ((Get-Item -LiteralPath $fixture.FullName -Force).Attributes -band [IO.FileAttributes]::ReparsePoint) -or
        @(Get-ChildItem -LiteralPath $fixture.FullName -Recurse -Force -Attributes ReparsePoint).Count) {
        throw 'Unexpected fixture tree.'
    }
    Remove-Item -LiteralPath $fixture.FullName -Recurse -Force
}
