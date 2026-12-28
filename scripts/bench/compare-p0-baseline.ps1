#requires -Version 7.0
<#
.SYNOPSIS
    对照 P0 的普通单入口突发和双入口持续轮。只读原报告，不重算中段边界。
.EXAMPLE
    $evidence = .\scripts\bench\compare-p0-baseline.ps1 -Single $burst -Sustained @($a, $b) -OutputPath '1/开发记录/验证证据/p0.json'
    $evidence.comparisons | Format-List
#>
param(
    [string[]]$Single = @(),
    [string[]]$Sustained = @(),
    [string]$OutputPath
)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot '../lib/project-runtime.ps1')
. (Join-Path $PSScriptRoot 'queue-capacity-milestone.ps1')
$root = Get-VfProjectRoot

function Resolve-BaselinePath([string]$Path) {
    $full = [IO.Path]::GetFullPath($Path, $PWD.Path)
    $relative = [IO.Path]::GetRelativePath($root, $full)
    if ([IO.Path]::IsPathRooted($relative) -or $relative -match '^\.\.([\\/]|$)') {
        throw "报告路径必须位于项目目录内 $Path"
    }
    $item = $root
    foreach ($part in $relative.Split([IO.Path]::DirectorySeparatorChar)) {
        $item = Join-Path $item $part
        if ((Test-Path -LiteralPath $item) -and
                ((Get-Item -LiteralPath $item -Force).Attributes -band [IO.FileAttributes]::ReparsePoint)) {
            throw "报告路径含链接 $item"
        }
    }
    return $full
}

function Read-BaselineRun([string]$Path, [string]$Profile) {
    $file = Resolve-BaselinePath $Path
    if (Test-Path -LiteralPath $file -PathType Container) {
        if (!(Test-Path -LiteralPath (Join-Path $file 'result.json') -PathType Leaf)) {
            $file = Join-Path $file 'adaptive-3x250'
        }
        $file = Resolve-BaselinePath (Join-Path $file 'result.json')
    }
    $dir = Split-Path -Parent $file
    $r = Get-Content -LiteralPath $file -Raw -Encoding utf8 | ConvertFrom-Json
    $e = $r.environment
    $d = $e.deployment
    $hot = $r.hotDelivery
    $seconds = if ($Profile -eq 'single') { 10 } else { 60 }
    $mixed = if ($Profile -eq 'single') { 60 } else { 100 }
    if ($r.scenario -ne 'mixed' -or $r.hotWindowDurationSeconds -ne $seconds -or
            ($Profile -eq 'single' -and $r.routing.entry -ne 'single') -or
            ($Profile -eq 'sustained' -and ($r.routing.entry -or $e.apiLayout -ne 'separate-hot-and-store-jvms'))) {
        throw "报告入口或窗口不符合 $Profile 对照 $file"
    }
    $files = [ordered]@{ 'result.json' = (Get-FileHash -LiteralPath $file).Hash }
    foreach ($name in @($r.hotArrivalEvidence, $r.routing.timeline)) {
        if (!$name) { continue }
        if ($name -notmatch '^[\w.-]+\.(csv|jsonl)$') { throw "时间线文件名无效 $name" }
        $timeline = Resolve-BaselinePath (Join-Path $dir $name)
        $files[$name] = if (Test-Path -LiteralPath $timeline -PathType Leaf) {
            (Get-FileHash -LiteralPath $timeline).Hash
        }
    }
    $settings = [ordered]@{
        burstRate = $r.burstRate; hotSeconds = $seconds; mixedSeconds = $r.mixedSeconds
        startAfterSeconds = $r.hotWindowOffsetSeconds; warmup = $r.warmup.count; warmupRate = $r.warmup.rate
        dispatch = $r.claimDispatch; engine = $r.claimEngineVersion; resultProtocol = $r.resultProtocol
        workers = $r.workers; workerRate = $r.workerRate; workerBatchSize = $r.workerBatchSize
        admissionBatch = $r.inboxAdmissionBatchSize; admissionMs = $r.inboxAdmissionBatchWindowMs
        storage = $e.mysqlStorage.mountType; mysqlVersion = $e.mysqlDurability.version
        syncBinlog = $e.mysqlDurability.syncBinlog; flushAtCommit = $e.mysqlDurability.innodbFlushLogAtTrxCommit
    }
    foreach ($field in @('javaVersion','dockerServerVersion','dockerCpuCount','dockerMemoryBytes',
            'loadLayout','apiLayout','resultApiLayout','maxParallelHotResultRequests','inboxWakeupMs',
            'apiGeneralConnections','apiRedemptionConnections','driverFixtureConnections',
            'hotApiGeneralConnections','workerTotalConnections','hotApiProcessors','workerProcessors',
            'ingressOutput','directWaitMs','sqlAdmissionMode','sqlFeedbackPolicy','directBurstWaitMs')) {
        $settings[$field] = $e.$field
    }
    $store = [ordered]@{}
    foreach ($flow in 'direct','read','redeem','supplier') {
        $store[$flow] = $r.flows.$flow | Select-Object planned,sent,valid,successfulP95Ms
    }
    $valid = @($store.Values | ForEach-Object { if ($null -ne $_.valid) { $_.valid } })
    $metrics = [ordered]@{
        planned = $r.plannedHot; sent = $r.sentHot; sentInWindow = $r.sentInHotWindow
        notSent = $r.notSentHot; accepted = $r.accepted; issued = $r.issued
        dispatchP95Ms = $r.hotDispatchP95Ms; receiptP95Ms = $hot.planToReceipt.p95Ms
        commitP95Ms = $hot.planToCommit.p95Ms; detailP95Ms = $hot.planToDetail.p95Ms
        receiptToQueryP95Ms = $r.livePolling.allHandoffs.receiptToFirstGet.p95Ms
        queryToBodyP95Ms = $r.livePolling.allHandoffs.firstGetToBody.p95Ms
        detailsVerified = $hot.detailsVerified; withinTwoSeconds = $hot.eligibleWithinTwoSeconds
        storeValid = if ($valid.Count -eq 4) { ($valid | Measure-Object -Sum).Sum }
        redeemP95Ms = $r.flows.redeem.successfulP95Ms; peakRedeemP95Ms = $r.hotWindowRedemption.successfulP95Ms
        supplierVoucherP95Ms = $r.supplierRequestToVoucherP95Ms; drainMs = $r.committedDrainMs
    }
    if ($Profile -eq 'sustained') { $metrics.middleCommits = $r.sustainedInterval.committed }
    $fingerprints = [ordered]@{
        jar = $r.workerJarSha256; appImage = $d.imageId; supplierImage = $d.supplierImageId
        supplierDbImage = $d.supplierDbImageId
    }
    if ($Profile -eq 'single') {
        # 单入口组仍部署网关。业务流量的实际去向由 routing 记录。
        $fingerprints.gatewayImage = $d.gatewayImageId
        $fingerprints.gatewayScript = $d.gatewayScriptSha256
    }
    [ordered]@{
        profile = $Profile; source = [IO.Path]::GetRelativePath($root, $file).Replace('\','/')
        files = $files; fingerprints = $fingerprints; settings = $settings
        metrics = $metrics; store = $store; sentBySecond = $r.hotSendsBySecond
        handoffs = $r.livePolling.allHandoffs; storeRejections = $r.storeClaimRejections
        routing = $r.routing; consistent = $r.consistent; sustainedInterval = $r.sustainedInterval
        audit = [ordered]@{
            complete = $r.localIssueAudit.complete; alerts = $r.applicationAudit.integrityAlerts
            missingAccepted = $r.missingAccepted; pendingOrUnknown = $r.pendingOrUnknown
            missingOrMismatchedHotFacts = $r.missingOrMismatchedHotFacts
            missingOrMismatchedBusinessFacts = $r.missingOrMismatchedBusinessFacts
        }
        commitBounds = $r.commitBoundaries.original
        commitClock = $r.commitClock | Select-Object valid,source,lowerClientOffsetMs,upperClientOffsetMs
        singleRunFailures = @(
            Get-Queue600ProfileFailures -Result $r -BurstSeconds $seconds -WarmupResults
            Get-QueueMilestoneFailures -Result $r -BurstRate 600 -BurstSeconds $seconds -MixedSeconds $mixed -UnitPool -ResultProtocol 'wait-with-voucher'
        )
    }
}

function Compare-BaselineRun($Before, $After) {
    $old = $Before.fingerprints + $Before.settings
    $new = $After.fingerprints + $After.settings
    $changed = @()
    $unknown = @()
    foreach ($key in $old.Keys) {
        if ($null -eq $old[$key] -or $null -eq $new[$key]) { $unknown += $key }
        elseif ($old[$key] -ne $new[$key]) { $changed += $key }
    }
    $delta = [ordered]@{}
    foreach ($key in $Before.metrics.Keys) {
        $delta[$key] = if ($null -ne $After.metrics[$key] -and $null -ne $Before.metrics[$key]) {
            $After.metrics[$key] - $Before.metrics[$key]
        }
    }
    [ordered]@{
        before = $Before.source; after = $After.source
        changed = $changed; unknown = $unknown; currentMinusHistorical = $delta
    }
}

# 固定 24 ms 的两次历史持续轮。未留存本机原始报告时显式列出缺项。
$missing = @()
$history = @(
    foreach ($stamp in '043601615','033147445','034445940') {
        $path = Resolve-BaselinePath (Join-Path $root ".local/perf/queued-capacity-20261216T${stamp}Z/adaptive-3x250/result.json")
        if (!(Test-Path -LiteralPath $path -PathType Leaf)) { $missing += $stamp; continue }
        $profile = if ($stamp -eq '043601615') { 'single' } else { 'sustained' }
        Read-BaselineRun $path $profile
    }
)
$current = @(
    foreach ($path in $Single) { Read-BaselineRun $path 'single' }
    foreach ($path in $Sustained) { Read-BaselineRun $path 'sustained' }
)
$report = [ordered]@{
    missingHistorical = $missing; history = $history; current = $current
    comparisons = @(
        foreach ($sample in $current) {
            foreach ($reference in $history) {
                if ($sample.profile -eq $reference.profile) { Compare-BaselineRun $reference $sample }
            }
        }
    )
    repeats = @(
        foreach ($profile in 'single','sustained') {
            $runs = @($current | Where-Object profile -eq $profile)
            for ($i = 1; $i -lt $runs.Count; $i++) {
                $pair = Compare-BaselineRun $runs[0] $runs[$i]
                [ordered]@{
                    profile = $profile; first = $pair.before; repeat = $pair.after
                    changed = $pair.changed; unknown = $pair.unknown
                    repeatMinusFirst = $pair.currentMinusHistorical
                }
            }
        }
    )
}
if ($OutputPath) {
    $output = Resolve-BaselinePath $OutputPath
    if ([IO.Path]::GetExtension($output) -ne '.json') { throw '输出文件须为 .json' }
    $json = $report | ConvertTo-Json -Depth 12
    $stream = [IO.File]::Open($output, [IO.FileMode]::CreateNew, [IO.FileAccess]::Write)
    try { $stream.Write([Text.Encoding]::UTF8.GetBytes($json)) } finally { $stream.Dispose() }
}
$report
