# 通过 HTTP 验证门店领券、跨店核销拒绝、同店并发核销与库存对账。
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
$admin = New-VfApiSession -BaseUrl $BaseUrl -Username 'admin-demo' -Password $AdminPassword
$sessions = [Collections.Generic.List[object]]::new()
$sessions.Add($admin)
try {
    $user = New-VfApiSession -BaseUrl $BaseUrl -Username 'user-demo' -Password $UserPassword
    $sessions.Add($user)
    $run = [Guid]::NewGuid().ToString('N').Substring(0, 12)
    $store = Invoke-VfApi $admin '/api/admin/stores' POST -ExpectedStatus 201 -Body @{name="咖啡店 A-$run"}
    $other = Invoke-VfApi $admin '/api/admin/stores' POST -ExpectedStatus 201 -Body @{name="咖啡店 B-$run"}
    $clerks = foreach ($member in @(@('a1',$store.id),@('a2',$store.id),@('b',$other.id))) {
        $username = "clerk-$run-$($member[0])"
        $password = [Guid]::NewGuid().ToString('N')
        $null = Invoke-VfApi $admin "/api/admin/stores/$($member[1])/clerks" POST -ExpectedStatus 201 -Body @{
            username=$username; password=$password
        }
        $clerk = New-VfApiSession $BaseUrl $username $password
        $sessions.Add($clerk)
        $clerk
    }
    $now = [DateTimeOffset]::UtcNow
    $campaign = Invoke-VfApi -Context $admin -Path '/api/admin/campaigns' -Method POST -ExpectedStatus 201 -Body @{
        name='API闭环-' + [Guid]::NewGuid().ToString('N').Substring(0,8)
        description='通过真实HTTP验证领取、核销与库存对账'; totalStock=20; fulfillmentMode='LOCAL'
        storeId=$store.id; redeemableItem='美式咖啡'; usageRules='仅限本店，每券一杯'
        startAt=$now.AddMinutes(-1).ToString('o'); endAt=$now.AddHours(1).ToString('o'); redeemEndAt=$now.AddDays(1).ToString('o')
    }
    $id = $campaign.id
    $null = Invoke-VfApi -Context $admin -Path "/api/admin/campaigns/$id/publish" -Method POST
    $offers = Invoke-VfApi $user "/api/campaigns?storeId=$($store.id)"
    if ($offers.items.id -notcontains $id) { throw 'Published campaign missing from its store.' }
    # 同一用户连续领取两次，第二次应复用原订单和原券。
    $first = Invoke-VfApi -Context $user -Path "/api/campaigns/$id/claim" -Method POST -ExpectedStatus 201
    $repeat = Invoke-VfApi -Context $user -Path "/api/campaigns/$id/claim" -Method POST
    if ($first.orderId -ne $repeat.orderId -or $first.voucherId -ne $repeat.voucherId -or !$repeat.replayed) {
        throw 'Repeated claim did not return the original order and voucher.'
    }
    $order = Invoke-VfApi -Context $user -Path "/api/me/fulfillments/by-campaign/$id"
    $voucher = Invoke-VfApi -Context $user -Path "/api/me/vouchers/$($first.voucherId)"
    if ($order.orderId -ne $first.orderId -or $voucher.id -ne $first.voucherId) { throw 'Owned record lookup mismatch.' }
    $code = $voucher.redemptionCode
    if (!$code -or $voucher.storeId -ne $store.id) { throw 'Missing store voucher details.' }
    $null = Invoke-VfApi $clerks[2] '/api/clerk/redemptions' POST -ExpectedStatus 403 -Body @{code=$code}
    $ownedPath = "/api/me/vouchers/$($voucher.id)"
    if ((Invoke-VfApi $user $ownedPath).status -ne 'UNUSED') { throw 'Rejected redemption changed the voucher.' }

    $apiHelpers = Join-Path $PSScriptRoot 'api-session.ps1'
    # 两个店员会话都就绪后再同时提交同一券码，验证只有一个请求产生新回执。
    $barrier = [Threading.Barrier]::new(2)
    try {
        $receipts = @($clerks[0..1] | ForEach-Object -Parallel {
            $ErrorActionPreference = 'Stop'
            . $using:apiHelpers
            $gate = $using:barrier
            if (!$gate.SignalAndWait([TimeSpan]::FromSeconds(10))) { throw 'Second clerk did not arrive.' }
            Invoke-VfApi $_ '/api/clerk/redemptions' POST -Body @{code=$using:code}
        } -ThrottleLimit 2)
    } finally { $barrier.Dispose() }
    if ($receipts.Count -ne 2 -or $receipts[0].id -ne $receipts[1].id -or
        @($receipts | Where-Object replayed).Count -ne 1 -or (Invoke-VfApi $user $ownedPath).status -ne 'USED') {
        throw 'Concurrent redemption did not return one receipt and one used voucher.'
    }
    # 业务闭环结束后检查预留归零，以及已发放库存和核销数量。
    $stats = Invoke-VfApi -Context $admin -Path "/api/admin/campaigns/$id/stats"
    if (!$stats.consistent -or $stats.availableStock -ne 19 -or $stats.reservedStock -ne 0 -or $stats.issuedStock -ne 1 -or $stats.redemptionCount -ne 1) {
        throw 'Inventory reconciliation failed.'
    }
    [pscustomobject]@{
        StoreId=$store.id; CampaignId=$id; OrderId=$first.orderId; VoucherId=$first.voucherId; ReceiptId=$receipts[0].id
        Available=$stats.availableStock; Reserved=$stats.reservedStock; Issued=$stats.issuedStock
        ClaimReplay=$repeat.replayed; ConcurrentRedemptions=$receipts.Count; Consistent=$stats.consistent
    } | ConvertTo-Json
} finally {
    foreach ($session in $sessions) { Close-VfApiSession $session }
}
