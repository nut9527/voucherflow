param([string]$BaseUrl = 'http://localhost:8080',
      [string]$AdminPassword = $env:VF_DEMO_ADMIN_PASSWORD,
      [string]$UserPassword = $env:VF_DEMO_USER_PASSWORD)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'load-local.ps1')
. (Join-Path $PSScriptRoot 'api-session.ps1')
if (!$AdminPassword -or !$UserPassword) {
    $settings = Get-LocalSettings
    if (!$AdminPassword) { $AdminPassword = $settings.VF_DEMO_ADMIN_PASSWORD }
    if (!$UserPassword) { $UserPassword = $settings.VF_DEMO_USER_PASSWORD }
}
$admin = New-VfApiSession $BaseUrl 'admin-demo' $AdminPassword
try {
    $user = New-VfApiSession $BaseUrl 'user-demo' $UserPassword
    $store = Invoke-VfApi $admin '/api/admin/stores' POST -ExpectedStatus 201 -Body @{name='限量券演示门店'}
    $now = [DateTimeOffset]::UtcNow
    $campaign = Invoke-VfApi $admin '/api/admin/campaigns' POST -ExpectedStatus 201 -Body @{
        name='门店限量券'; description='开场限量发放'; totalStock=1; fulfillmentMode='LOCAL'; claimMode='QUEUED'
        storeId=$store.id; redeemableItem='美式咖啡'; usageRules='每券一杯'
        startAt=$now.AddMinutes(-1).ToString('o'); endAt=$now.AddHours(1).ToString('o'); redeemEndAt=$now.AddDays(1).ToString('o')
    }
    $id = $campaign.id
    $null = Invoke-VfApi $admin "/api/admin/campaigns/$id/publish" POST
    $headers = $null
    $receipt = Invoke-VfApi $user "/api/campaigns/$id/claim" POST -ExpectedStatus 202 -ResponseHeaders ([ref]$headers)
    $deadline = [DateTimeOffset]::UtcNow.AddSeconds(60)
    do {
        Start-Sleep -Seconds ([Math]::Max(1,[int]($headers['Retry-After'] | Select-Object -First 1)))
        $response = Invoke-WebRequest -Uri "$($user.BaseUrl)/api/me/claims/$($receipt.claimId)" -WebSession $user.Session -TimeoutSec 10 -Headers @{'X-Claim-Ticket'=$receipt.ticket}
        $result = ($response.Content | ConvertFrom-Json).data
        if ($result.status -notin @('QUEUED','PROCESSING')) { break }
        $headers = $response.Headers
    } while ([DateTimeOffset]::UtcNow -lt $deadline)
    if ($result.status -ne 'FULFILLED') { throw "领取未完成，状态 $($result.status)，原因 $($result.reason)" }
    $voucher = Invoke-VfApi $user "/api/me/vouchers/$($result.voucherId)"
    $stats = Invoke-VfApi $admin "/api/admin/campaigns/$id/stats"
    if (!$stats.consistent -or $stats.issuedStock -ne 1 -or $stats.availableStock -ne 0 -or $voucher.id -ne $result.voucherId) {
        throw '券包和活动账本不一致。'
    }
    [pscustomobject]@{CampaignId=$id; ClaimId=$receipt.claimId; OrderId=$result.orderId; VoucherId=$voucher.id; Status=$voucher.status; Consistent=$stats.consistent} | ConvertTo-Json
} finally {
    if ($user) { Close-VfApiSession $user }
    Close-VfApiSession $admin
}
