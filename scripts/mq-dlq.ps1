# 导出领取死信，按归档中的编号从同一 Broker 重投原文。
param(
    [Parameter(Mandatory)][ValidateSet('Export','Replay')][string]$Action,
    [Parameter(Mandatory)][string]$Archive,
    [long]$BeginEpochMillis = ([DateTimeOffset]::UtcNow.AddDays(-1).ToUnixTimeMilliseconds()),
    [long]$EndEpochMillis = ([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()),
    [string[]]$ComposeFiles = @('compose.yaml'),
    [ValidatePattern('^[a-z0-9][a-z0-9_-]{0,62}$')][string]$Project = 'voucherflow-local',
    [switch]$UnitPool
)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'compose-context.ps1')
$compose = Get-ProjectComposeArguments -ComposeFiles $ComposeFiles -Project $Project
$topic = if ($UnitPool) { 'vf_claim_unit_requests' } else { 'vf_claim_requests' }
$deadLetterTopic = if ($UnitPool) { '%DLQ%vf_claim_unit_workers' } else { '%DLQ%vf_claim_workers' }
$root = [IO.Path]::GetFullPath((Split-Path -Parent $PSScriptRoot))
$archivePath = [IO.Path]::GetFullPath((Join-Path $root $Archive))
if (!$archivePath.StartsWith($root + [IO.Path]::DirectorySeparatorChar, [StringComparison]::OrdinalIgnoreCase)) {
    throw 'Archive must be inside the project.'
}

function Get-ClaimDeadLetters([long]$Begin, [long]$End) {
    if ($Begin -ge $End) { throw 'Invalid dead-letter time range.' }
    $output = @(docker @compose exec -T broker sh mqadmin printMsg -n namesrv:9876 -t $deadLetterTopic -c UTF-8 -b $Begin -e $End 2>&1)
    if ($LASTEXITCODE -ne 0 -or ($output -join ' ') -match 'Exception|command failed') { throw 'Dead-letter lookup failed.' }
    foreach ($line in $output) {
        if ($line -notmatch '^MSGID: ') { continue }
        if ($line -notmatch '^MSGID: (?<id>\S+) .*?, storeTimestamp=(?<stored>\d+), .*? BODY: (?<body>.*)$') {
            throw 'Cannot read the broker timestamp or body from a dead-letter record.'
        }
        $stored = [long]$Matches.stored
        if ($stored -ge $Begin -and $stored -lt $End) {
            [pscustomobject]@{ messageId = $Matches.id; body = $Matches.body }
        }
    }
}

if ($Action -eq 'Export') {
    if (Test-Path -LiteralPath $archivePath) { throw 'Choose a new archive path.' }
    $messages = @(Get-ClaimDeadLetters $BeginEpochMillis $EndEpochMillis)
    if (!$messages.Count -or $messages.Count -gt 1000) { throw 'Choose a range containing 1 to 1000 messages.' }
    New-Item -ItemType Directory -Force -Path (Split-Path -Parent $archivePath) | Out-Null
    [ordered]@{ topic = $topic; begin = $BeginEpochMillis; end = $EndEpochMillis; messages = $messages } |
        ConvertTo-Json -Depth 4 | Set-Content -LiteralPath $archivePath -Encoding utf8NoBOM
    Write-Host "Exported $($messages.Count) claim messages."
} else {
    $archiveData = Get-Content -Raw -LiteralPath $archivePath | ConvertFrom-Json
    $archiveTopic = if ($archiveData.topic) { $archiveData.topic } else { 'vf_claim_requests' }
    if ($archiveTopic -cne $topic) { throw 'Archive belongs to a different claim engine.' }
    $originals = @{}
    foreach ($record in (Get-ClaimDeadLetters $archiveData.begin $archiveData.end)) {
        $originals[$record.messageId] = $record.body
    }
    if (!$archiveData.messages.Count -or $archiveData.messages.Count -gt 1000) { throw 'Invalid message count.' }
    foreach ($record in $archiveData.messages) {
        if (!$originals.ContainsKey($record.messageId) -or $originals[$record.messageId] -cne $record.body) {
            throw "Message differs from broker dead letter: $($record.messageId)"
        }
    }
    foreach ($record in $archiveData.messages) {
        $body = $originals[$record.messageId]
        $result = @(docker @compose exec -T broker sh mqadmin sendMessage -n namesrv:9876 -t $topic -p $body 2>&1)
        if ($LASTEXITCODE -ne 0 -or ($result -join ' ') -notmatch '\bSEND_OK\b') { throw "Broker failed to confirm $($record.messageId)" }
    }
    Write-Host "Replayed $($archiveData.messages.Count) claim messages."
}
