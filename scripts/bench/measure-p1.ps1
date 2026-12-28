#requires -Version 7.2
# Fixed-response gateway comparison, independent of the application's Compose project.
[CmdletBinding()]
param(
    [switch]$Smoke,
    [ValidateSet('host','bridge')][string[]]$Paths = @('host','bridge'),
    [ValidateSet(0,30)][int[]]$Fresh = @(0,30),
    [string]$HostNode = $(if ($env:VF_P0_NODE) { $env:VF_P0_NODE } else { 'node' })
)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot '../lib/project-runtime.ps1')
$root = Get-VfProjectRoot
$id = [guid]::NewGuid().ToString('N')
$stamp = [datetime]::UtcNow.ToString('yyyyMMddTHHmmssfffZ')
$network = "vf-p1-$id"
$work = Join-Path $root ".local/tmp/p1-$id"
$reports = ".local/perf/p1-$stamp-$($id.Substring(0,8))"
$src = @('src/test/java/com/example/voucherflow/GatewayHttpTransport.java',
    'src/test/java/com/example/voucherflow/ArrivalPacer.java','scripts/p1/GatewayLoad.java')
$files = $src + @('scripts/p0/socket-peer.mjs','scripts/p0/fixture.mjs','scripts/p1/backend.mjs',
    'deploy/gateway/server.mjs','scripts/p1/node-gateway.mjs','scripts/p1/nginx.conf',
    'scripts/p1/report.mjs','scripts/bench/measure-p1.ps1','scripts/lib/project-runtime.ps1','pom.xml')
$oldClient = $env:VF_P0_NODE
$created = $netId = $null

function Assert-P1Exit([string]$Step) {
    if ($LASTEXITCODE -ne 0) { throw "P1 $Step failed ($LASTEXITCODE)" }
}
function Get-P1Files {
    $hashes = [ordered]@{}
    foreach ($file in $files) { $hashes[$file] = (Get-FileHash -LiteralPath $file).Hash }
    return $hashes
}
function Get-P1Mount([string]$File) {
    "type=bind,source=$root/$File,target=/vf/$File,readonly"
}
function Invoke-P1Round([string]$Gateway, [string]$Route, [int]$Rate, [string]$Out) {
    $null = New-Item -ItemType Directory -Path $Out
    $common = @('run','--detach','--rm','--pull','never','--network',$network,'--read-only',
        '--log-driver','none','--tmpfs','/tmp:rw,noexec,nosuid,size=16m')
    $backend = $proxy = $job = $null
    try {
        $resultPort = if ($Gateway -eq 'nginx') { '8082' } else { '8081' }
        $backend = docker @common --name "$network-backend" --network-alias fixture --user node `
            --env "RESULT_PORT=$resultPort" --mount (Get-P1Mount 'scripts/p1/backend.mjs') `
            --mount (Get-P1Mount 'scripts/p0/fixture.mjs') --entrypoint node $nodeId /vf/scripts/p1/backend.mjs
        Assert-P1Exit 'fixed response server'
        $argsProxy = $common + @('--name',"$network-gateway",'--network-alias','gateway','--publish','127.0.0.1::8080')
        if ($Gateway -eq 'node') {
            $proxy = docker @argsProxy --user node --mount (Get-P1Mount 'deploy/gateway/server.mjs') `
                --mount (Get-P1Mount 'scripts/p1/node-gateway.mjs') --entrypoint node $nodeId /vf/scripts/p1/node-gateway.mjs
        } else {
            $proxy = docker @argsProxy --user nginx --mount (Get-P1Mount 'scripts/p1/nginx.conf') `
                --entrypoint nginx $nginxId -c /vf/scripts/p1/nginx.conf -g 'daemon off;'
        }
        Assert-P1Exit 'gateway'
        $binding = docker port $proxy 8080/tcp
        Assert-P1Exit 'published port'
        if ($binding -notmatch '^127\.0\.0\.1:(\d+)$') { throw "Unexpected loopback binding" }
        $port = $Matches[1]
        $ready = $false
        for ($i = 0; $i -lt 18; ++$i) {
            try {
                $stats = Invoke-RestMethod "http://127.0.0.1:$port/p1/stats" -TimeoutSec 2 -NoProxy
                if ($stats.at) { $ready = $true; break }
            } catch { Start-Sleep -Milliseconds 250 }
        }
        if (!$ready) { throw 'Gateway readiness check failed' }
        if (!$Smoke) {
            $job = Start-ThreadJob -ArgumentList $proxy,$backend -ScriptBlock {
                param($proxyId, $backendId)
                for ($sample = 0; $sample -lt 90; ++$sample) {
                    $point = [ordered]@{ at = [datetimeoffset]::UtcNow.ToUnixTimeMilliseconds() }
                    foreach ($name in 'gateway','backend') {
                        $target = if ($name -eq 'gateway') { $proxyId } else { $backendId }
                        $data = @(docker exec $target cat /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/memory.current /proc/net/tcp /proc/net/netstat)
                        if ($LASTEXITCODE) { return }
                        $point[$name + 'CpuUs'] = [long](($data -match '^usage_usec ')[0] -split ' ')[1]
                        $point[$name + 'Bytes'] = [long]($data -match '^\d+$')[0]
                        if ($name -eq 'gateway') {
                            $listen = @($data -match '^\s*\d+: \w+:1F90\s+\S+\s+0A ')
                            if ($listen.Count) { $point['listenQueue'] = [Convert]::ToInt32((($listen[0].Trim() -split '\s+')[4] -split ':')[1],16) }
                            $tcp = @($data -match '^TcpExt:')
                            if ($tcp.Count -eq 2) {
                                foreach ($metric in 'ListenOverflows','ListenDrops') {
                                    $idx = [array]::IndexOf(($tcp[0] -split '\s+'),$metric)
                                    if ($idx -gt 0) { $point[$metric] = [long]($tcp[1] -split '\s+')[$idx] }
                                }
                            }
                        }
                    }
                    $point
                    Start-Sleep -Milliseconds 850
                }
            }
        }
        $mode = if ($Smoke) { 'smoke' } else { 'full' }
        java -XX:-UsePerfData -Xms256m -Xmx1g "-Djava.io.tmpdir=$work" "-Duser.home=$work" -cp "$work$([IO.Path]::PathSeparator)$gatewayClasspath" `
            com.example.voucherflow.GatewayLoad $Gateway $Route $network $port $Rate $mode $Out
        Assert-P1Exit 'load driver'
    } finally {
        try {
            if ($job) {
                Stop-Job $job
                $points = @(Receive-Job $job)
                Remove-Job $job
                ConvertTo-Json -InputObject $points -Depth 4 | Set-Content "$Out/resources.json" -Encoding utf8NoBOM
            }
        } finally {
            $containers = @($proxy,$backend | Where-Object { $_ -match '^[a-f0-9]{64}$' })
            if ($containers.Count) { docker stop --timeout 3 @containers | Out-Null; Assert-P1Exit 'container cleanup' }
        }
    }
    node scripts/p1/report.mjs $Out $Gateway $Route
    Assert-P1Exit 'report'
}

Push-Location $root
try {
    foreach ($dir in '.local','.local/tmp','.local/perf') {
        if ((Get-Item -LiteralPath $dir -Force).Attributes -band [IO.FileAttributes]::ReparsePoint) { throw "Unexpected link $dir" }
    }
    $created = New-Item -ItemType Directory -Path $work
    $env:VF_P0_NODE = (Get-Command $HostNode -CommandType Application | Select-Object -First 1).Source
    if ((& $env:VF_P0_NODE --version) -ne 'v22.14.0') { throw 'Set -HostNode to the Node 22.14.0 executable' }
    $gatewayClasspath = Get-VfGatewayClasspath -WorkDirectory $work
    javac -J-XX:-UsePerfData "-J-Djava.io.tmpdir=$work" "-J-Duser.home=$work" --release 21 -encoding UTF-8 -cp $gatewayClasspath -d $work @src
    Assert-P1Exit 'compile'
    $nodeId = docker image inspect --format '{{.Id}}' 'public.ecr.aws/docker/library/node:22.14.0-alpine'
    Assert-P1Exit 'node image'
    $nginxId = docker image inspect --format '{{.Id}}' 'public.ecr.aws/docker/library/nginx:1.28.0-alpine'
    Assert-P1Exit 'nginx image'
    $fingerprints = Get-P1Files
    $order = if ($Smoke) { 'node','nginx' } else { 'node','nginx','nginx','node' }
    $null = New-Item -ItemType Directory -Path $reports
    $manifest = [ordered]@{
        utc = $stamp; smoke = $Smoke.IsPresent; paths = $Paths; fresh = $Fresh; order = $order
        nodeImage = $nodeId; nginxImage = $nginxId; hostNode = (Get-FileHash -LiteralPath $env:VF_P0_NODE).Hash
        clientVersion = '22.14.0'; files = $fingerprints
        docker = (docker info --format '{{.ServerVersion}} {{.NCPU}} {{.MemTotal}}')
    }
    $manifest | ConvertTo-Json -Depth 6 | Set-Content "$reports/manifest.json" -Encoding utf8NoBOM
    Write-Output "P1 reports $reports"
    $netId = docker network create --driver bridge $network
    Assert-P1Exit 'isolated network'
    $index = 0
    $misses = @()
    foreach ($rate in $Fresh) {
        foreach ($route in $Paths) {
            foreach ($gateway in $order) {
                $name = '{0:D2}-{1}-{2}-{3}' -f (++$index),$route,$rate,$gateway
                Write-Output "P1 start $name"
                if (((Get-P1Files) | ConvertTo-Json -Compress) -ne ($fingerprints | ConvertTo-Json -Compress)) {
                    throw 'Source files changed during comparison'
                }
                Invoke-P1Round $gateway $route $rate "$reports/$name"
                $summary = Get-Content -Raw "$reports/$name/summary.json" | ConvertFrom-Json
                if (!$summary.valid) { throw "P1 invalid routing or connection plan $name" }
                if (!$summary.passed) { $misses += $name }
            }
        }
    }
    Write-Output "P1 complete $reports"
    if ($misses.Count) { throw "P1 missed target $($misses -join ', ')" }
} finally {
    try {
        if ($netId -match '^[a-f0-9]{64}$') { docker network rm $netId | Out-Null; Assert-P1Exit 'network cleanup' }
    } finally {
        $env:VF_P0_NODE = $oldClient
        if ($created -and $created.FullName -eq $work -and $created.Parent.FullName -eq (Join-Path $root '.local/tmp') -and
                !((Get-Item -LiteralPath $work -Force).Attributes -band [IO.FileAttributes]::ReparsePoint) -and
                !(Get-ChildItem -LiteralPath $work -Recurse -Force -Attributes ReparsePoint)) {
            Remove-Item -LiteralPath $work -Recurse -Force
        }
        Pop-Location
    }
}
