# 相同 HTTP 路径、会话、限流与 Hikari 预算下，比较本地领取的库存桶数。
param([ValidateRange(1,32)][int[]]$Buckets=@(1,8,32),
      [ValidateRange(1,1000)][int[]]$Rates=@(70),
      [ValidateRange(1,60)][int]$Seconds=40,
      [ValidateRange(1,10)][int]$Rounds=3)
$ErrorActionPreference='Stop'
. (Join-Path $PSScriptRoot 'project-runtime.ps1')
$projectRoot=Split-Path -Parent $PSScriptRoot
$run='direct-'+[DateTime]::UtcNow.ToString('yyyyMMddTHHmmssfffZ')
$resultRoot=Join-Path $projectRoot ".local/perf/$run"
$null=New-Item -ItemType Directory -Path $resultRoot
@{bucketCounts=$Buckets; rates=$Rates; seconds=$Seconds; rounds=$Rounds; maxInflight=128; hikariPool=16} |
    ConvertTo-Json | Set-Content -Encoding utf8NoBOM -LiteralPath (Join-Path $resultRoot 'parameters.json')
foreach ($bucket in $Buckets) {
    $argsList=@('test-compile','-Dtest=LocalClaimLoadCheck',"-Dvf.load.rates=$($Rates -join ',')",
        "-Dvf.load.seconds=$Seconds","-Dvf.load.rounds=$Rounds","-Dvf.load.buckets=$bucket",
        "-Dvf.load.output=.local/perf/$run/buckets-$bucket.json",'surefire:test')
    $exitCode=Invoke-ProjectMaven -MavenArguments $argsList
    if ($exitCode -ne 0) { throw "库存桶数 $bucket 的压测失败，分轮结果保存在 $resultRoot" }
}
Write-Output $resultRoot
