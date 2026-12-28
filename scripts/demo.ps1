# 三种演示共用登录和会话清理。Supplier 需先运行 .\start.cmd -Faults。
param(
    [Parameter(Mandatory)][ValidateSet('Flow','Queued','Supplier')][string]$Scenario,
    [string]$BaseUrl = 'http://localhost:8080',
    [string]$AdminPassword = $env:VF_DEMO_ADMIN_PASSWORD,
    [string]$UserPassword = $env:VF_DEMO_USER_PASSWORD,
    [string]$SupplierUrl = 'http://localhost:8090',
    [string]$SupplierToken = $env:VF_SUPPLIER_API_TOKEN
)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'lib/project-runtime.ps1')
$apiHelpers = Join-Path $PSScriptRoot 'lib/api-session.ps1'
. $apiHelpers

if ($Scenario -ne 'Supplier' -and ($PSBoundParameters.ContainsKey('SupplierUrl') -or $PSBoundParameters.ContainsKey('SupplierToken'))) {
    throw 'SupplierUrl and SupplierToken require -Scenario Supplier.'
}
if (!$AdminPassword -or !$UserPassword -or ($Scenario -eq 'Supplier' -and !$SupplierToken)) {
    $settings = Get-LocalSettings
    if (!$AdminPassword) { $AdminPassword = $settings.VF_DEMO_ADMIN_PASSWORD }
    if (!$UserPassword) { $UserPassword = $settings.VF_DEMO_USER_PASSWORD }
    if ($Scenario -eq 'Supplier' -and !$SupplierToken) { $SupplierToken = $settings.VF_SUPPLIER_API_TOKEN }
}

# 通过 HTTP 验证门店领券、跨店核销拒绝、同店并发核销与库存对账。
function Invoke-FlowDemo {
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
}

# 凭领取回执查询最终结果，并核对券包和活动库存。
function Invoke-QueuedDemo {
    $store = Invoke-VfApi $admin '/api/admin/stores' POST -ExpectedStatus 201 -Body @{name='限量券演示门店'}
    $now = [DateTimeOffset]::UtcNow
    $campaign = Invoke-VfApi $admin '/api/admin/campaigns' POST -ExpectedStatus 201 -Body @{
        name='门店限量券'; description='开场限量发放'; totalStock=1; fulfillmentMode='LOCAL'; claimMode='QUEUED'
        storeId=$store.id; redeemableItem='美式咖啡'; usageRules='每券一杯'
        startAt=$now.AddMinutes(-1).ToString('o'); endAt=$now.AddHours(1).ToString('o'); redeemEndAt=$now.AddDays(1).ToString('o')
    }
    $id = $campaign.id
    $null = Invoke-VfApi $admin "/api/admin/campaigns/$id/publish" POST
    $result = Request-VfQueuedClaim $user $id
    if ($result.status -ne 'FULFILLED') { throw "领取未完成，状态 $($result.status)，原因 $($result.reason)" }
    $voucher = Invoke-VfApi $user "/api/me/vouchers/$($result.voucherId)"
    $stats = Invoke-VfApi $admin "/api/admin/campaigns/$id/stats"
    if (!$stats.consistent -or $stats.issuedStock -ne 1 -or $stats.availableStock -ne 0 -or $voucher.id -ne $result.voucherId) {
        throw '券包和活动账本不一致。'
    }
    [pscustomobject]@{CampaignId=$id; ClaimId=$result.claimId; OrderId=$result.orderId; VoucherId=$voucher.id; Status=$voucher.status; Consistent=$stats.consistent} | ConvertTo-Json
}

# 演示供应商响应丢失后的查单恢复，以及明确拒绝后的库存释放。
function Set-SupplierFaults([bool]$Drop,[bool]$Pause) {
    $supplierHeaders = @{ Authorization='Bearer '+$SupplierToken }
    $body=@{ dropNextResponse=$Drop;pauseCallbacks=$Pause } | ConvertTo-Json
    $null=Invoke-RestMethod ($SupplierUrl.TrimEnd('/')+'/supplier/faults') -Method Put -Headers $supplierHeaders -ContentType 'application/json' -Body $body -TimeoutSec 10
}

function Invoke-SupplierDemo {
    function New-SupplierCampaign([string]$Product) {
        $now=[DateTimeOffset]::UtcNow
        $created=Invoke-VfApi -Context $admin -Path '/api/admin/campaigns' -Method POST -ExpectedStatus 201 -Body @{
            name='供应商履约-'+[Guid]::NewGuid().ToString('N').Substring(0,8);description='供应商幂等、查询恢复与库存核对'
            totalStock=1;fulfillmentMode='SUPPLIER';supplierId='simulator';productCode=$Product;contractVersion='v1'
            storeId=$store.id; redeemableItem=$Product; usageRules='凭券到店兑换一次'
            startAt=$now.AddMinutes(-1).ToString('o');endAt=$now.AddHours(1).ToString('o');redeemEndAt=$now.AddDays(1).ToString('o')
        }
        $null=Invoke-VfApi -Context $admin -Path "/api/admin/campaigns/$($created.id)/publish" -Method POST
        return $created.id
    }
    # 轮询并记录途经状态，既验证终态，也验证响应丢失时出现 UNKNOWN。
    function Wait-Fulfillment([string]$Campaign,[string]$Expected) {
        $deadline=[DateTimeOffset]::UtcNow.AddSeconds(120)
        $states=[Collections.Generic.HashSet[string]]::new()
        do {
            $order=Invoke-VfApi -Context $user -Path "/api/me/fulfillments/by-campaign/$Campaign"
            $null=$states.Add($order.fulfillmentStatus)
            if($order.fulfillmentStatus -eq $Expected) { return @{ Order=$order;States=@($states | ForEach-Object { $_ }) } }
            if($order.fulfillmentStatus -in @('FULFILLED','FAILED')) { throw "Unexpected terminal status: $($order.fulfillmentStatus)" }
            Start-Sleep -Milliseconds 250
        } while([DateTimeOffset]::UtcNow -lt $deadline)
        throw "Fulfillment did not reach $Expected; observed $($states -join ',')."
    }

    $store=Invoke-VfApi $admin '/api/admin/stores' POST -ExpectedStatus 201 -Body @{name='供应商履约演示门店'}
    # 同时暂停回调并丢失一次响应，让主应用通过主动查单恢复发放结果。
    Set-SupplierFaults -Drop $true -Pause $true
    $success=New-SupplierCampaign -Product 'course'
    $accepted=Invoke-VfApi -Context $user -Path "/api/campaigns/$success/claim" -Method POST -ExpectedStatus 202
    $recovered=Wait-Fulfillment -Campaign $success -Expected 'FULFILLED'
    if($recovered.States -notcontains 'UNKNOWN') { throw 'UNKNOWN was not observed during response-loss recovery.' }
    $replay=Invoke-VfApi -Context $user -Path "/api/campaigns/$success/claim" -Method POST
    if($replay.orderId -ne $accepted.orderId -or !$replay.replayed) { throw 'Claim replay changed the order.' }
    $confirmed=Invoke-VfApi -Context $admin -Path "/api/admin/campaigns/$success/stats"
    if(!$confirmed.consistent -or $confirmed.issuedStock -ne 1 -or $confirmed.reservedStock -ne 0) { throw 'Success inventory did not reconcile.' }
    # 商品 reject 触发供应商明确拒绝，用于验证只释放一次预留库存。
    Set-SupplierFaults -Drop $false -Pause $true
    $rejected=New-SupplierCampaign -Product 'reject'
    $null=Invoke-VfApi -Context $user -Path "/api/campaigns/$rejected/claim" -Method POST -ExpectedStatus 202
    $failed=Wait-Fulfillment -Campaign $rejected -Expected 'FAILED'
    $released=Invoke-VfApi -Context $admin -Path "/api/admin/campaigns/$rejected/stats"
    if(!$released.consistent -or $released.availableStock -ne 1 -or $released.reservedStock -ne 0 -or $released.issuedStock -ne 0) { throw 'Rejected fulfillment did not release exactly one reservation.' }
    [pscustomobject]@{ RecoveredOrder=$accepted.orderId;ObservedStates=$recovered.States;FailedOrder=$failed.Order.orderId;Confirmed=$confirmed.consistent;Released=$released.consistent } | ConvertTo-Json
}

$admin = New-VfApiSession -BaseUrl $BaseUrl -Username 'admin-demo' -Password $AdminPassword
$sessions = [Collections.Generic.List[object]]::new()
$sessions.Add($admin)
try {
    $user = New-VfApiSession -BaseUrl $BaseUrl -Username 'user-demo' -Password $UserPassword
    # 保留各场景的退出顺序，Flow 还会登记三个店员会话。
    if ($Scenario -eq 'Flow') { $sessions.Add($user) } else { $sessions.Insert(0, $user) }
    switch ($Scenario) {
        'Flow'     { Invoke-FlowDemo }
        'Queued'   { Invoke-QueuedDemo }
        'Supplier' { Invoke-SupplierDemo }
    }
} finally {
    try {
        if ($Scenario -eq 'Supplier') { Set-SupplierFaults -Drop $false -Pause $false }
    } finally {
        foreach ($session in $sessions) { Close-VfApiSession $session }
    }
}
