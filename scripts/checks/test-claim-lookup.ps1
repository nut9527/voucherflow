#Requires -Version 7.2
# 无网络的演示客户端契约测试。替身只存在于脚本作用域。
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot '../lib/api-session.ps1')
$id = [guid]::NewGuid().ToString('D')
$legacy = "/api/me/claims/$id"
$hot = "/hot$legacy"
if ((Get-VfClaimPath @{claimId=$id}) -ne $legacy) { throw '旧回执回退错误' }
if ((Get-VfClaimPath @{claimId=$id;resultWaitUrl="$hot/wait"}) -ne "$hot/wait") { throw '等待地址错误' }
foreach ($fake in @("https://invalid.example$hot", "//$hot", "$hot?next=1", "/api/me/claims/$([guid]::NewGuid())")) {
    $denied = $false
    try { $null = Get-VfClaimPath @{claimId=$id; statusUrl=$fake} } catch { $denied = $true }
    if (!$denied) { throw '不应向其他目标转发领取票据' }
}

function Start-Sleep { param([int]$Seconds) $delays.Add($Seconds) }
function Invoke-WebRequest {
    param($Uri,$Headers,$WebSession,$TimeoutSec,$MaximumRedirection,$Method,[switch]$SkipHttpErrorCheck)
    if ($Method -eq 'POST') {
        $script:posted++
        if ($script:posted -gt 1) { throw '不允许重发申请' }
        if ($failure -eq 'disconnect') { throw [System.Net.Http.HttpRequestException]::new('测试断连') }
        $body = @{data=@{claimId=$id;statusUrl=$hot;ticket='test'}} | ConvertTo-Json
        return @{StatusCode=$failure;Headers=@{'Retry-After'='7'};Content=$body}
    }
    if ($Uri -ne $expected -or $MaximumRedirection -ne 0) { throw '查询路由或重定向策略错误' }
    if ($Headers.ContainsKey('X-Claim-Ticket') -ne $hasReceipt) { throw '查询票据不匹配' }
    $status = $statuses.Dequeue()
    $content = @{data=@{claimId=$id;status='FULFILLED'}} | ConvertTo-Json
    return @{StatusCode=$status;Headers=@{'Retry-After'='3'};Content=$content}
}
$context = @{BaseUrl='http://127.0.0.1';Session=$null}
foreach ($hasReceipt in @($true,$false)) {
    $delays = [Collections.Generic.List[int]]::new()
    $statuses = [Collections.Generic.Queue[int]]::new([int[]]@(429,404,503,200))
    $expected = $context.BaseUrl + $(if ($hasReceipt) { $hot } else { '/api/me/claims/by-campaign/11' })
    $received = if ($hasReceipt) { @{claimId=$id;statusUrl=$hot;resultWaitUrl="$hot/wait";ticket='test'} }
    $result = Wait-VfClaim $context 11 $received @{'Retry-After'='2'}
    if ($result.claimId -ne $id -or ($delays -join ',') -ne '2,3,3,3') { throw '查询重试间隔错误' }
}
foreach ($failure in @('disconnect',503,429,202,200)) {
    $script:posted = 0
    $hasReceipt = $failure -eq 202
    $expected = $context.BaseUrl + $(if ($hasReceipt) { $hot } else { '/api/me/claims/by-campaign/11' })
    $delays.Clear()
    $statuses = [Collections.Generic.Queue[int]]::new([int[]]@(200))
    if ($failure -eq 429) {
        try { $null = Request-VfQueuedClaim $context 11; throw '入口限流未识别' }
        catch { if ($_.Exception.Message -notmatch '至少 7 秒') { throw } }
    } else {
        $found = Request-VfQueuedClaim $context 11
        if ($found.claimId -ne $id -or ($failure -in 202,503 -and $delays[0] -ne 7)) { throw '领取找回失败' }
        if ($failure -eq 200 -and $delays.Count) { throw '终态后不应继续查询' }
    }
    if ($script:posted -ne 1) { throw '申请发送次数错误' }
}
Write-Host '领取地址、原号找回、票据范围、单次提交和 Retry-After 测试通过。'
