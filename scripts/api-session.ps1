# 封装演示与验证脚本共用的登录会话、CSRF 请求和退出操作。
function New-VfApiSession {
    param([string]$BaseUrl, [string]$Username, [string]$Password)
    $base = $BaseUrl.TrimEnd('/')
    $token = Invoke-RestMethod "$base/api/auth/csrf" -SessionVariable session -TimeoutSec 10
    $null = Invoke-RestMethod "$base/api/auth/login" -Method Post -WebSession $session -TimeoutSec 10 `
        -Headers @{ $token.data.headerName = $token.data.token } -ContentType 'application/x-www-form-urlencoded' `
        -Body @{ username=$Username; password=$Password }
    # 登录会更新安全上下文，因此重新获取供后续写请求使用的 CSRF 令牌。
    $token = Invoke-RestMethod "$base/api/auth/csrf" -WebSession $session -TimeoutSec 10
    return [pscustomobject]@{ BaseUrl=$base; Session=$session; Headers=@{ $token.data.headerName=$token.data.token } }
}

# 按用例给定的状态码校验响应，跨店核销返回的 403 也可作为预期结果。
function Invoke-VfApi {
    param(
        [Parameter(Mandatory)]$Context,
        [Parameter(Mandatory)][string]$Path,
        [ValidateSet('GET','POST','PUT')][string]$Method = 'GET',
        [hashtable]$Body,
        [int]$ExpectedStatus = 200,
        [ref]$ResponseHeaders
    )
    $request = @{ Uri=$Context.BaseUrl+$Path; Method=$Method; WebSession=$Context.Session; TimeoutSec=10 }
    if ($Method -ne 'GET') { $request.Headers = $Context.Headers }
    if ($null -ne $Body) {
        $request.ContentType = 'application/json; charset=utf-8'
        $request.Body = [Text.Encoding]::UTF8.GetBytes(($Body | ConvertTo-Json -Depth 10))
    }
    $response = Invoke-WebRequest @request -SkipHttpErrorCheck
    if ($response.StatusCode -ne $ExpectedStatus) { throw "${Method} ${Path}: expected $ExpectedStatus, got $($response.StatusCode)" }
    if ($null -ne $ResponseHeaders) { $ResponseHeaders.Value = $response.Headers }
    return ($response.Content | ConvertFrom-Json).data
}

function Close-VfApiSession {
    param([Parameter(Mandatory)]$Context)
    $null = Invoke-VfApi -Context $Context -Path '/api/auth/logout' -Method POST
}

# 票据只能发给当前站点、当前领取号的查询接口，不跟随重定向。
function Get-VfClaimPath {
    param([Parameter(Mandatory)]$Receipt)
    $id = [guid]::ParseExact($Receipt.claimId, 'D').ToString('D')
    $path = if ($Receipt.statusUrl) { $Receipt.statusUrl }
            elseif ($Receipt.resultWaitUrl) { $Receipt.resultWaitUrl }
            else { "/api/me/claims/$id" }
    if ($path -cnotmatch "^/(hot/)?api/me/claims/$id(/wait)?$") { throw '领取回执查询地址不匹配' }
    return $path
}

function Wait-VfClaim {
    param([Parameter(Mandatory)]$Context, [Parameter(Mandatory)][long]$CampaignId,
          $Receipt, $ResponseHeaders, [int]$TimeoutSeconds = 60)
    $headers = @{}
    if ($Receipt) {
        $path = Get-VfClaimPath $Receipt
        $headers['X-Claim-Ticket'] = $Receipt.ticket
    } else {
        $path = "/api/me/claims/by-campaign/$CampaignId"
    }
    $deadline = [DateTimeOffset]::UtcNow.AddSeconds($TimeoutSeconds)
    while ($true) {
        $delay = if ($ResponseHeaders) { [int]($ResponseHeaders['Retry-After'] | Select-Object -First 1) } else { 1 }
        $delay = [Math]::Max(1,$delay)
        if ([DateTimeOffset]::UtcNow.AddSeconds($delay) -ge $deadline) { throw '领取结果待确认，请稍后按活动查询，勿重复提交' }
        Start-Sleep -Seconds $delay
        $response = Invoke-WebRequest -Uri ($Context.BaseUrl+$path) -Headers $headers -WebSession $Context.Session `
            -TimeoutSec 10 -MaximumRedirection 0 -SkipHttpErrorCheck
        $ResponseHeaders = $response.Headers
        if ($response.StatusCode -in 404,429,503) { continue }
        if ($response.StatusCode -ne 200) { throw "领取查询失败，HTTP $($response.StatusCode)" }
        $result = ($response.Content | ConvertFrom-Json).data
        if ($Receipt -and $result.claimId -ne $Receipt.claimId) { throw '领取结果与回执不一致' }
        if ($result.status -notin 'QUEUED','PROCESSING') { return $result }
    }
}

function Request-VfQueuedClaim {
    param([Parameter(Mandatory)]$Context, [Parameter(Mandatory)][long]$CampaignId)
    try {
        $response = Invoke-WebRequest -Uri "$($Context.BaseUrl)/api/campaigns/$CampaignId/claim" -Method POST `
            -Headers $Context.Headers -WebSession $Context.Session -TimeoutSec 10 -MaximumRedirection 0 -SkipHttpErrorCheck
    } catch [System.Net.Http.HttpRequestException], [System.OperationCanceledException] {
        # 响应丢失，按原账号和活动找回。切勿在异常处理中重发 POST。
        return Wait-VfClaim $Context $CampaignId
    }
    switch ([int]$response.StatusCode) {
        200 { return ($response.Content | ConvertFrom-Json).data }
        202 { return Wait-VfClaim $Context $CampaignId ($response.Content | ConvertFrom-Json).data $response.Headers }
        429 {
            $retry = [Math]::Max(1,[int]($response.Headers['Retry-After'] | Select-Object -First 1))
            throw "入口限流，请等待至少 $retry 秒后按活动 $CampaignId 查询。本次没有自动重发申请。"
        }
        { $_ -in 502,503,504 } { return Wait-VfClaim $Context $CampaignId $null $response.Headers }
        default { throw "领取入口返回 HTTP $($response.StatusCode)，请按活动 $CampaignId 核查。" }
    }
}
