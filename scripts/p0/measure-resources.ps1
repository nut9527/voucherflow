#requires -Version 7.2
# Run in a second PowerShell on Windows, using the id from vf-claim-check:<id>.
param([Parameter(Mandatory)][ValidatePattern('^[0-9a-f]{32}$')][string]$DeploymentId)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$build = Join-Path $root ".local/tmp/compose-run-$DeploymentId"
$file = Join-Path $root ".local/perf/p0-resources-$DeploymentId.jsonl"
foreach ($path in '.local','.local/perf','.local/tmp') {
    if ((Get-Item -LiteralPath (Join-Path $root $path) -Force).Attributes -band [IO.FileAttributes]::ReparsePoint) {
        throw "Unexpected link $path"
    }
}
if (!(Test-Path -LiteralPath $build -PathType Container)) { throw 'No matching deployment in progress' }
$null = New-Item -ItemType File -Path $file

function Read-P0GatewayCounters($data) {
    $gate = @(docker ps --filter 'name=vf-claim-bench-' --filter 'label=com.docker.compose.service=gateway' -q)
    if ($gate.Count -ne 1) { return }
    $lines = @(docker exec $gate[0] cat /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/memory.current /sys/fs/cgroup/io.stat /proc/net/dev /proc/net/netstat /proc/net/tcp 2>$null)
    if ($LASTEXITCODE) { return }
    $data['gatewayCpuUs'] = [long](($lines -match '^usage_usec ')[0] -split ' ')[1]
    $data['gatewayBytes'] = [long]($lines -match '^\d+$')[0]
    $bytes = 0L
    foreach ($line in $lines -match ' [rw]bytes=') {
        foreach ($match in [regex]::Matches($line,'[rw]bytes=(\d+)')) { $bytes += [long]$match.Groups[1].Value }
    }
    $data['gatewayIoBytes'] = $bytes
    $net = @($lines -match '^\s*eth\d+:')
    if ($net.Count) {
        $n = $net[0].Trim() -split '\s+'
        $data['rx'] = [long]$n[1]
        $data['tx'] = [long]$n[9]
    }
    $ext = @($lines -match '^TcpExt:')
    if ($ext.Count -eq 2) {
        foreach ($key in 'ListenOverflows','ListenDrops','TCPTimeouts') {
            $i = [array]::IndexOf(($ext[0] -split '\s+'), $key)
            if ($i -gt 0) { $data[$key] = [long]($ext[1] -split '\s+')[$i] }
        }
    }
    $listen = @($lines -match '^\s*\d+: \w+:1F90\s+\S+\s+0A ')
    if ($listen.Count) {
        $data['listenQueue'] = [Convert]::ToInt32((($listen[0].Trim() -split '\s+')[4] -split ':')[1],16)
    }
}

$begin = Get-Date
$last = $begin
$count = 0
while ((Test-Path -LiteralPath $build -PathType Container) -and ((Get-Date) - $begin).TotalMinutes -lt 48) {
    $data = [ordered]@{ at = [datetimeoffset]::UtcNow.ToUnixTimeMilliseconds() }
    Read-P0GatewayCounters $data
    try {
        $data['cpuPct'] = (Get-CimInstance Win32_PerfFormattedData_PerfOS_Processor -Filter "Name='_Total'").PercentProcessorTime
        $data['freeMb'] = (Get-CimInstance Win32_PerfFormattedData_PerfOS_Memory).AvailableMBytes
        $data['diskQueue'] = (Get-CimInstance Win32_PerfFormattedData_PerfDisk_PhysicalDisk -Filter "Name='_Total'").CurrentDiskQueueLength
        $data['networkQueue'] = (Get-CimInstance Win32_PerfFormattedData_Tcpip_NetworkInterface | Measure-Object -Maximum OutputQueueLength).Maximum
    } catch { $data['missingHost'] = $true }
    $data['endAt'] = [datetimeoffset]::UtcNow.ToUnixTimeMilliseconds()
    $data | ConvertTo-Json -Compress | Add-Content -LiteralPath $file -Encoding utf8NoBOM
    if ($count++ -eq 0 -or ((Get-Date) - $last).TotalSeconds -gt 90) {
        $last = Get-Date
        Write-Output "resource samples=$count host=$($data.cpuPct) mem=$($data.freeMb) gateway=$($data.gatewayCpuUs)"
    }
    Start-Sleep -Milliseconds 2100
}
Write-Output "resources complete $file $count"
