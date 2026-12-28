#Requires -Version 7.2
# 显式选择异地库和位点。Fetch 只落到新目录，不启动 MySQL，不替换现有归档。
[CmdletBinding()]
param(
    [Parameter(Mandatory)][ValidateSet('Publish','Fetch','Catalog')][string]$Action,
    [ValidatePattern('^[a-z0-9][a-z0-9-]{0,30}$')][string]$Run,
    [ValidatePattern('^[0-9]{6}-[0-9]{10}$')][string]$Checkpoint,
    [ValidatePattern('^[a-z0-9][a-z0-9-]{0,30}$')][string]$ToRun
)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot '../lib/project-runtime.ps1')
$verify = Join-Path $PSScriptRoot 'sql-log-recovery.ps1'
$client = Join-Path $PSScriptRoot 'sql-offsite.mjs'
$root = Get-VfProjectRoot
$local = $Run
$staging = $null
$keyVersion = if ($env:VF_SQL_BACKUP_KEY_VERSION) { $env:VF_SQL_BACKUP_KEY_VERSION } else { 'default' }
if ($keyVersion -cnotmatch '^[A-Za-z0-9._-]{1,64}$') { throw 'Invalid backup key version.' }
if ($Action -eq 'Catalog') {
    if ($Run -or $Checkpoint -or $ToRun) { throw 'Catalog does not accept a local path or checkpoint.' }
    $catalog = node $client Catalog
    if ($LASTEXITCODE -ne 0 -or !$catalog) { throw 'Cannot read the independent backup catalog.' }
    return ($catalog | ConvertFrom-Json)
}
if (!$Run -or !$Checkpoint) { throw 'Publish and Fetch require Run and Checkpoint.' }
if ($Action -eq 'Publish') {
    if ($ToRun) { throw 'ToRun is for Fetch only.' }
    $null = & $verify -Action Verify -Run $Run -Checkpoint $Checkpoint
} else {
    if (!$ToRun) { throw 'Fetch requires a fresh ToRun.' }
    $parent = $root
    foreach ($part in '.local','recovery') {
        $parent = Join-Path $parent $part
        if (!(Test-Path -LiteralPath $parent)) { $null = New-Item -ItemType Directory -Path $parent }
        $item = Get-Item -LiteralPath $parent -Force
        if (!$item.PSIsContainer -or ($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
            throw 'Unexpected recovery path.'
        }
    }
    $destination = Join-Path $parent $ToRun
    if (Test-Path -LiteralPath $destination) { throw 'Never replace an existing recovery run.' }
    $local = 'fetch-' + [guid]::NewGuid().ToString('N').Substring(0,20)
    $staging = New-Item -ItemType Directory -Path (Join-Path $parent $local)
}
try {
    $verb = if ($Action -eq 'Publish') { 'Publish' } else { 'Fetch' }
    $output = node $client $verb $Run $Checkpoint $local
    if ($LASTEXITCODE -ne 0 -or !$output) { throw "Offsite $verb failed. Keep the verified local archive." }
    $result = $output | ConvertFrom-Json
    if ($result.checkpoint -cne $Checkpoint -or $result.run -cne $Run) { throw 'Wrong backup identity.' }
    if ($staging) {
        $check = & $verify -Action Verify -Run $local -Checkpoint $Checkpoint
        if ($check.state -ne 'VERIFIED') { throw 'Downloaded archive was not verified.' }
        [IO.Directory]::Move($staging.FullName, $destination)
        $staging = $null
        $result | Add-Member -NotePropertyName localRun -NotePropertyValue $ToRun
    } else {
        $result | Add-Member -NotePropertyName keyVersion -NotePropertyValue $keyVersion
        & (Join-Path $PSScriptRoot 'backup-policy.ps1') -Receipt $result
    }
    $result
} finally {
    if ($staging) {
        if ($local -cnotmatch '^fetch-[0-9a-f]{20}$' -or $staging.FullName -ne (Join-Path $parent $local) -or
            ((Get-Item -LiteralPath $staging.FullName -Force).Attributes -band [IO.FileAttributes]::ReparsePoint) -or
            @(Get-ChildItem -LiteralPath $staging.FullName -Force -Recurse -Attributes ReparsePoint).Count) {
            throw 'Refusing to remove unexpected temporary path.'
        }
        Remove-Item -LiteralPath $staging.FullName -Recurse -Force
    }
}
