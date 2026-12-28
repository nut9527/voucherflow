#requires -Version 7.2
# Isolated client calibration. No database, login, supplier or production endpoints.
[CmdletBinding()]
param(
    [ValidateSet('java','node')][string]$Engine = 'java',
    [ValidateSet('host','bridge')][string[]]$Paths = @('host'),
    [ValidateRange(1,2400)][int[]]$Rates = @(600,1200,1800),
    [ValidateRange(1,60)][int]$Seconds = 60,
    [ValidateRange(0,500)][int]$WaitMs = 25,
    [ValidateRange(1,1024)][int[]]$Slots = @(96),
    [ValidateRange(0,10000)][int]$CloseEvery = 20
)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot '../lib/project-runtime.ps1')
$root = Get-VfProjectRoot
$uid = [guid]::NewGuid().ToString('N')
$network = "vf-p0-$uid"
$nodeImage = 'public.ecr.aws/docker/library/node:22.14.0-alpine'
$javaImage = 'eclipse-temurin:21-jre'
$networkCreated = $false
$work = Join-Path $root ".local/tmp/p0-$uid"
$stamp = [datetime]::UtcNow.ToString('yyyyMMddTHHmmssfffZ')
$reports = ".local/perf/p0-$stamp-$($uid.Substring(0,8))"
$source = 'src/test/java/com/example/voucherflow/GatewayHttpTransport.java',
          'src/test/java/com/example/voucherflow/ArrivalPacer.java',
          'src/test/java/vfload/GatewayHttpPeer.java','scripts/p0/Calibration.java'
$files = $source + @('scripts/p0/fixture.mjs','scripts/p0/socket-peer.mjs','scripts/p0/report.mjs',
                      'scripts/bench/measure-p0.ps1','scripts/lib/project-runtime.ps1','pom.xml')
function Get-P0Fingerprints {
    $hashes = [ordered]@{}
    foreach ($file in $files) { $hashes[$file] = (Get-FileHash -LiteralPath $file).Hash }
    return $hashes
}
function Assert-P0Exit([string]$stage) {
    if ($LASTEXITCODE -ne 0) { throw "P0 $stage failed ($LASTEXITCODE)" }
}

$created = $null
Push-Location $root
try {
    foreach ($dir in @('.local','.local/tmp','.local/perf')) {
        if ((Test-Path -LiteralPath $dir) -and ((Get-Item -LiteralPath $dir -Force).Attributes -band [IO.FileAttributes]::ReparsePoint)) {
            throw "Unexpected link $dir"
        }
    }
    $created = New-Item -ItemType Directory -Path $work
    $classes = (New-Item -ItemType Directory -Path (Join-Path $work 'classes')).FullName
    $jar = Join-Path $work 'peer.jar'
    $fingerprints = Get-P0Fingerprints
    $opts = @('-J-XX:-UsePerfData',"-J-Djava.io.tmpdir=$work","-J-Duser.home=$work")
    $gatewayClasspath = Get-VfGatewayClasspath -WorkDirectory $work
    javac @opts --release 21 -encoding UTF-8 -cp $gatewayClasspath -d $classes @source
    Assert-P0Exit 'compile'
    jar @opts --create --file $jar -C $classes vfload
    Assert-P0Exit 'peer jar'
    $nodeId = docker image inspect --format '{{.Id}}' $nodeImage
    Assert-P0Exit 'Node image'
    $jreId = docker image inspect --format '{{.Id}}' $javaImage
    Assert-P0Exit 'JRE image'
    $docker = docker info --format '{{.ServerVersion}} {{.NCPU}} {{.MemTotal}}'
    Assert-P0Exit 'engine'
    $null = New-Item -ItemType Directory -Path $reports
    $manifest = [ordered]@{
        utc = $stamp; engine = $Engine; rates = $Rates; seconds = $Seconds; paths = $Paths
        slots = $Slots; waitMs = $WaitMs; closeEvery = $CloseEvery; files = $fingerprints
        nodeImage = $nodeId; javaImage = $jreId; docker = $docker
        hostJava = (java -XX:-UsePerfData --version | Select-Object -First 1)
        hostNode = (node --version); hostProcessors = [Environment]::ProcessorCount
    }
    $manifest | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath "$reports/manifest.json" -Encoding utf8NoBOM
    Write-Output "P0 reports $reports"
    $netId = docker network create --driver bridge $network
    Assert-P0Exit 'isolated network'
    $networkCreated = $true
    $failed = @()
    $index = 0
    foreach ($rate in $Rates) {
        foreach ($workers in $Slots) {
            foreach ($route in $Paths) {
                $index++
                $run = "$index-$Engine-$route-$rate-$workers"
                if ((Get-P0Fingerprints | ConvertTo-Json -Compress) -ne ($fingerprints | ConvertTo-Json -Compress)) {
                    throw 'Calibration sources changed during comparison'
                }
                $out = "$reports/$run"
                $null = New-Item -ItemType Directory -Path $out
                Write-Output "P0 start $run ${Seconds}s wait=${WaitMs}ms closeEvery=$CloseEvery"
                $fixture = docker run --detach --rm --pull never --name "$network-$index" --network $network --network-alias gateway --read-only --log-driver none --user node --publish 127.0.0.1::8080 --env HOST=0.0.0.0 --mount "type=bind,source=$root/scripts/p0/fixture.mjs,target=/fixture.mjs,readonly" --entrypoint node $nodeId /fixture.mjs
                Assert-P0Exit 'fixture start'
                try {
                    $binding = docker port $fixture 8080/tcp
                    Assert-P0Exit 'loopback port'
                    if ($binding -notmatch '^127\.0\.0\.1:(\d+)$') { throw 'Expected one loopback port' }
                    $port = $Matches[1]
                    $ready = $false
                    for ($attempt=0; $attempt -lt 30; $attempt++) {
                        try {
                            $ready = (Invoke-RestMethod -Uri "http://127.0.0.1:$port/health" -TimeoutSec 1 -NoProxy).ok
                            if ($ready) { break }
                        } catch { Start-Sleep -Milliseconds 200 }
                    }
                    if (!$ready) { throw 'Calibration fixture unavailable' }
                    java -XX:-UsePerfData -Xms256m -Xmx1g "-Djava.io.tmpdir=$work" "-Duser.home=$work" -cp "$classes$([IO.Path]::PathSeparator)$gatewayClasspath" com.example.voucherflow.Calibration $Engine $route $jar $network $port $rate $Seconds $WaitMs $workers $CloseEvery $out
                    Assert-P0Exit 'driver'
                } finally {
                    docker stop --timeout 5 $fixture | Out-Null
                    Assert-P0Exit 'fixture cleanup'
                }
                node scripts/p0/report.mjs $out
                Assert-P0Exit 'report'
                $summary = Get-Content -Raw -LiteralPath "$out/summary.json" | ConvertFrom-Json
                if (!$summary.passed) { $failed += $run }
            }
        }
    }
    Write-Output "P0 complete $reports"
    if ($failed.Count) { throw "P0 calibration failed $($failed -join ', ')" }
} finally {
    try {
        if ($networkCreated) {
            docker network rm $netId | Out-Null
            Assert-P0Exit 'network cleanup'
        }
    } finally {
        if ($created -and $created.FullName -eq $work -and $created.Parent.FullName -eq (Join-Path $root '.local/tmp') -and
                !(Get-ChildItem -LiteralPath $work -Recurse -Force -Attributes ReparsePoint) -and
                !((Get-Item -LiteralPath $work -Force).Attributes -band [IO.FileAttributes]::ReparsePoint)) {
            Remove-Item -LiteralPath $work -Recurse -Force
        }
        Pop-Location
    }
}
