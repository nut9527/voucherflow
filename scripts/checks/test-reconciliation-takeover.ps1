#Requires -Version 7.2
# 在独立 Docker 内网中终止持有对账租约的 JVM，验证对端只重查未提交的订单。
[CmdletBinding()]
param(
    [ValidatePattern('^(target|\.local/tmp/[A-Za-z0-9_-]+)$')]
    [string]$BuildDirectory = 'target',
    [switch]$Preflight
)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot '../lib/project-runtime.ps1')
$directory = Get-VfProjectRoot
foreach ($part in ($BuildDirectory.Split('/') + 'voucherflow.jar')) {
    $directory = Join-Path $directory $part
    if ((Get-Item -LiteralPath $directory -Force).Attributes -band [IO.FileAttributes]::ReparsePoint) {
        throw "构建路径不能经过链接 $directory"
    }
}
$jar = (Get-Item -LiteralPath $directory).FullName
$sha = (Get-FileHash -LiteralPath $jar -Algorithm SHA256).Hash
$archive = [IO.Compression.ZipFile]::OpenRead($jar)
try {
    $worker = $archive.GetEntry('BOOT-INF/classes/com/example/voucherflow/reconciliation/ReconciliationWorker.class')
    if (!$worker) { throw '缺少可执行的对账应用 JAR，请先打包' }
    $reader = [IO.StreamReader]::new($worker.Open())
    try {
        if (!$reader.ReadToEnd().Contains('worker-enabled')) { throw '请重新打包包含对账角色开关的应用' }
    } finally { $reader.Dispose() }
} finally { $archive.Dispose() }

# 同一份供应商夹具，通过 URL 前缀记录实际查单的实例。首次查询第 3 笔时不回应。
$supplierScript = @'
const http = require('node:http');
let waiting = false;
http.createServer((req, res) => {
  const match = /^\/(blue|green)\/supplier\/fulfillments\/00000000-0000-4000-8000-00000000000([123])$/.exec(req.url);
  if (!match || req.method !== 'GET' || req.headers.authorization !== 'Bearer ' + process.env.API_KEY) {
    res.writeHead(403).end();
    return;
  }
  const [, peer, number] = match;
  console.log(peer + ' ' + number);
  if (number === '3' && !waiting) {
    waiting = true;
    return;
  }
  const success = number === '3';
  res.writeHead(200, {'Content-Type':'application/json'});
  res.end(JSON.stringify({
    requestNo:req.url.split('/').pop(), productCode:'coffee', subjectRef:'user-' + number,
    status:success ? 'SUCCEEDED' : 'ACCEPTED', resultVersion:success ? 2 : 1,
    voucherRef:success ? 'confirmed-3' : null
  }));
}).listen(8090, '0.0.0.0');
'@
if ($Preflight) {
    $supplierScript | node --check
    if ($LASTEXITCODE -ne 0) { throw '供应商夹具语法错误' }
    return [pscustomobject]@{ jarSha256 = $sha; preflight = 'PASS' }
}

$run = [guid]::NewGuid().ToString('N')
$project = "vf-recon-$run"
$database = "recon_$run"
$secret = [guid]::NewGuid().ToString('N')
$apiKey = [guid]::NewGuid().ToString('N')
$containers = @{}
$network = $null

# 禁止自动拉取、端口映射和外部数据库访问。只将一次性凭据放入 Docker 子进程环境。
function Invoke-DrillDocker([string[]]$Command, [hashtable]$Environment = @{}, [string]$Sql, [switch]$Probe) {
    $process = [Diagnostics.Process]::new()
    try {
        $start = $process.StartInfo
        $start.FileName = 'docker'
        $start.UseShellExecute = $false
        $start.CreateNoWindow = $true
        $start.RedirectStandardOutput = $true
        $start.RedirectStandardError = $true
        $start.RedirectStandardInput = $true
        foreach ($item in $Command) { $start.ArgumentList.Add($item) }
        foreach ($item in $Environment.GetEnumerator()) { $start.Environment[$item.Key] = $item.Value }
        [void]$process.Start()
        $output = $process.StandardOutput.ReadToEndAsync()
        $errors = $process.StandardError.ReadToEndAsync()
        if ($Sql) { $process.StandardInput.WriteLine($Sql) }
        $process.StandardInput.Close()
        if (!$process.WaitForExit(30000)) {
            $process.Kill()
            throw "Docker 操作超时 $($Command[0])"
        }
        if ($process.ExitCode) {
            if ($Probe) { return }
            throw "Docker $($Command[0]) 失败 $($errors.Result.Trim())"
        }
        return $output.Result.Trim()
    } finally { $process.Dispose() }
}

function Start-DrillContainer([string]$Name, [hashtable]$Environment, [string[]]$Options) {
    $argsList = @('create','--pull=never','--network',$project,'--network-alias',$Name,
        '--label',"voucherflow.drill=$project",'--name',"$project-$Name")
    foreach ($key in $Environment.Keys) { $argsList += @('--env',$key) }
    $container = Invoke-DrillDocker -Command ($argsList + $Options) -Environment $Environment
    if ($container -notmatch '^[a-f0-9]{64}$') { throw "创建演练容器失败 $Name" }
    $containers[$Name] = $container
    [void](Invoke-DrillDocker @('start',$container))
}

function Invoke-DrillSql([string]$Query, [switch]$Probe) {
    $client = 'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql --connect-timeout=2 -h127.0.0.1 -udrill --batch --skip-column-names --raw "$MYSQL_DATABASE"'
    Invoke-DrillDocker -Command @('exec','-i',$containers.db,'sh','-c',$client) -Sql $Query -Probe:$Probe
}

function Wait-DrillStep([string]$Step, [int]$Seconds, [scriptblock]$Check) {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    do {
        $result = & $Check
        if ($result) { return $result }
        Start-Sleep -Milliseconds 200
    } while ($timer.Elapsed.TotalSeconds -lt $Seconds)
    throw "演练超时 $Step"
}

try {
    $javaImage = 'eclipse-temurin:21-jre@sha256:0b99b3376fbb50dbf9c0af8535fdd5b8eb0d3fdfc8b1e4967f383b6919f6901a'
    if (!(Invoke-DrillDocker @('image','inspect','--format','{{.Id}}',$javaImage) -Probe)) {
        $javaImage = 'voucherflow:local'
    }
    $javaId = Invoke-DrillDocker @('image','inspect','--format','{{.Id}}',$javaImage)
    $network = Invoke-DrillDocker @('network','create','--internal','--label',"voucherflow.drill=$project",$project)
    if ($network -notmatch '^[a-f0-9]{64}$') { throw '缺少独立网络 ID' }
    Start-DrillContainer db @{
        MYSQL_DATABASE = $database; MYSQL_USER = 'drill'; MYSQL_PASSWORD = $secret
        MYSQL_ROOT_PASSWORD = [guid]::NewGuid().ToString('N')
    } @('--tmpfs','/var/lib/mysql:rw,size=768m',
        'mysql:8.4@sha256:a81d043930e51745522bd5c430961cf8286f0a23f0a9a2a6e0108f7ea71b0902',
        '--default-time-zone=+00:00','--character-set-server=utf8mb4')
    Start-DrillContainer supplier @{ API_KEY = $apiKey } @('--user','node','--entrypoint','node',
        'public.ecr.aws/docker/library/node:22.14.0-alpine','-e',$supplierScript)
    [void](Wait-DrillStep '空白临时 MySQL' 75 {
        (Invoke-DrillSql "SELECT CONCAT(DATABASE(),':',COUNT(*)) FROM information_schema.tables WHERE table_schema=DATABASE()" -Probe) -eq "${database}:0"
    })

    $callbackKey = [guid]::NewGuid().ToString('N')
    foreach ($name in 'blue','green') {
        Start-DrillContainer $name @{
            VF_DB_HOST = 'db'; VF_DB_PORT = '3306'; VF_DB_NAME = $database
            VF_DB_USER = 'drill'; VF_DB_PASSWORD = $secret
            VF_SUPPLIER_ENABLED = 'true'; VF_SUPPLIER_URL = "http://supplier:8090/$name"
            VF_SUPPLIER_API_TOKEN = $apiKey; VF_SUPPLIER_CALLBACK_SECRET = $callbackKey
            VOUCHERFLOW_METRICS_ENABLED = 'false'; VOUCHERFLOW_FULFILLMENT_WORKERENABLED = 'false'
            VOUCHERFLOW_RECONCILIATION_WORKERENABLED = 'true'
            VOUCHERFLOW_RECONCILIATION_INTERVALMS = '350'; VF_RECONCILIATION_BATCH_SIZE = '2'
        } @('--mount',"type=bind,source=$jar,target=/tmp/scan.jar,readonly",'--entrypoint','java',
            $javaId,'-XX:ActiveProcessorCount=2','-Xmx384m','-Duser.home=/tmp','-jar','/tmp/scan.jar')
    }
    $health = @'
exec 3<>/dev/tcp/127.0.0.1/8080 && printf 'GET /actuator/health/readiness HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n' >&3 && grep -q '^HTTP/1.1 200 ' <&3 && echo ready
'@
    foreach ($name in 'blue','green') {
        [void](Wait-DrillStep "$name 就绪" 90 {
            (Invoke-DrillDocker @('exec',$containers[$name],'bash','-c',$health) -Probe) -eq 'ready'
        })
    }
    if ((Invoke-DrillSql 'SELECT COUNT(*) FROM reconciliation_runs') -ne '0') { throw '临时库已有对账任务' }
    $scanClock = [Diagnostics.Stopwatch]::StartNew()
    [void](Invoke-DrillSql @'
START TRANSACTION;
INSERT INTO users(id,username,password_hash,role) VALUES
    (1,'first','unused','USER'),(2,'second','unused','USER'),(3,'third','unused','USER'),(4,'admin','unused','ADMIN');
INSERT INTO campaigns(id,name,total_stock,status,start_at,end_at,redeem_end_at,fulfillment_mode,supplier_id,product_code,contract_version,created_by)
VALUES (1,'handoff',3,'ACTIVE',NOW()-INTERVAL 1 HOUR,NOW()+INTERVAL 1 HOUR,NOW()+INTERVAL 2 HOUR,'SUPPLIER','simulator','coffee','v1',4);
INSERT INTO campaign_stock_buckets(campaign_id,bucket_no,capacity,available_stock,reserved_stock) VALUES(1,0,3,0,3);
INSERT INTO fulfillment_orders(id,request_no,campaign_id,user_id,fulfillment_mode,supplier_id,contract_version,product_code,
    subject_ref,request_fingerprint,idempotency_deadline_at,status,expires_at,job_state)
SELECT id,CONCAT('00000000-0000-4000-8000-00000000000',id),1,id,'SUPPLIER','simulator','v1','coffee',
    CONCAT('user-',id),SHA2(username,256),NOW()+INTERVAL 1 HOUR,'PENDING',NOW()+INTERVAL 2 HOUR,'READY'
FROM users WHERE role='USER';
INSERT INTO stock_ledger(order_id,campaign_id,entry_type,delta_available,delta_reserved,delta_issued)
SELECT id,1,'RESERVE',-1,1,0 FROM fulfillment_orders;
INSERT INTO reconciliation_runs(id,campaign_id,cutoff_at,upper_order_id) VALUES (1,1,UTC_TIMESTAMP(3),3);
COMMIT;
'@)
    $owner = Wait-DrillStep '第二页进入供应商查单' 25 {
        $calls = Invoke-DrillDocker @('logs',$containers.supplier)
        if ($calls -match '(?m)^(blue|green) 3\r?$') { $Matches[1] }
    }
    $secondPageMs = $scanClock.ElapsedMilliseconds
    $interruption = [Diagnostics.Stopwatch]::StartNew()
    [void](Invoke-DrillDocker @('kill','--signal=KILL',$containers[$owner]))
    $peer = if ($owner -eq 'blue') { 'green' } else { 'blue' }
    if ((Invoke-DrillDocker @('wait',$containers[$owner])) -ne '137') { throw '中断容器未按预期退出' }
    $jvmExitMs = $interruption.ElapsedMilliseconds

    # 存活实例至少再轮询三次。有效租约期间游标、差异数和账目快照必须保持不变。
    $checkpoint = @'
SELECT UNIX_TIMESTAMP(accounting_observed_at) FROM reconciliation_runs WHERE id=1 AND campaign_id=1
  AND state='RUNNING' AND lease_until>UTC_TIMESTAMP(3) AND last_seen_id=2 AND scanned_count=2
  AND accounting_valid=1 AND upper_order_id=3 AND (SELECT COUNT(*) FROM reconciliation_diffs)=2
'@
    $observed = Invoke-DrillSql $checkpoint
    Start-Sleep -Milliseconds 1500
    if (!$observed -or (Invoke-DrillSql $checkpoint) -ne $observed) { throw '中断后有效租约或已提交的第一页异常' }
    $expires = Invoke-DrillSql @'
UPDATE reconciliation_runs SET lease_until=TIMESTAMPADD(SECOND,2,UTC_TIMESTAMP(3))
WHERE id=1 AND campaign_id=1 AND state='RUNNING' AND scanned_count=2 AND lease_until>UTC_TIMESTAMP(3);
SELECT UNIX_TIMESTAMP(lease_until) FROM reconciliation_runs WHERE id=1 AND ROW_COUNT()=1;
'@
    if ($expires -notmatch '^\d+\.\d+$') { throw '未能缩短演练任务租期' }
    [void](Wait-DrillStep '接管并完成扫描' 20 {
        (Invoke-DrillSql 'SELECT state FROM reconciliation_runs WHERE id=1') -eq 'COMPLETED'
    })
    $interruption.Stop()
    $scanClock.Stop()
    $afterExpiryMs = Invoke-DrillSql "SELECT ROUND((UNIX_TIMESTAMP(finished_at)-$expires)*1000) FROM reconciliation_runs WHERE id=1"
    if ($afterExpiryMs -notmatch '^\d+$') { throw '无法确认从租约到期到对账完成的用时' }
    $verified = Invoke-DrillSql @"
SELECT COUNT(*) FROM reconciliation_runs WHERE id=1 AND last_seen_id=3 AND scanned_count=3
  AND lease_token IS NULL AND lease_until IS NULL AND UNIX_TIMESTAMP(finished_at)>=$expires
  AND UNIX_TIMESTAMP(accounting_observed_at)=$observed AND accounting_valid=1
  AND (SELECT COUNT(*) FROM reconciliation_diffs)=3
  AND (SELECT COUNT(DISTINCT order_id) FROM reconciliation_diffs WHERE run_id=1 AND
      ((order_id IN (1,2) AND diff_type='AWAITING_CONFIRMATION' AND supplier_version=1)
       OR (order_id=3 AND diff_type='REMOTE_SUCCESS_LOCAL_OPEN' AND supplier_version=2)))=3
  AND (SELECT COUNT(*) FROM fulfillment_orders WHERE status='PENDING' AND attempt_count=0)=3
  AND (SELECT COUNT(*) FROM stock_ledger)=3 AND (SELECT COUNT(*) FROM user_vouchers)=0
"@
    $history = (Invoke-DrillDocker @('logs',$containers.supplier)) -split '\r?\n'
    if ($verified -ne '1' -or $history.Count -ne 4 -or $history[0] -notmatch '^(blue|green) 1$' -or
        $history[1] -notmatch '^(blue|green) 2$' -or $history[2] -ne "$owner 3" -or $history[3] -ne "$peer 3") {
        throw "接管后游标、差异、库存或查单序列异常 $history"
    }
    [pscustomobject]@{
        result = 'PASS'; jarSha256 = $sha; interrupted = $owner; resumed = $peer
        committedBefore = 2; committedAfter = 3; distinctDifferences = 3; supplierQueries = $history
        # 宿主机计时包括轮询与 Docker 调用。到期后的时差单独用 MySQL 时钟计算。
        secondPageObservedMs = $secondPageMs; killToJvmExitMs = $jvmExitMs
        killToCompletionObservedMs = $interruption.ElapsedMilliseconds
        shortenedLeaseSeconds = 2; expiryToCommitMs = [long]$afterExpiryMs
        totalObservedMs = $scanClock.ElapsedMilliseconds
    }
} finally {
    # 仅按本次 create 返回的完整 ID 清理，不查找、不匹配任何其他项目资源。
    $failures = @()
    foreach ($id in $containers.Values) {
        try { [void](Invoke-DrillDocker @('rm','--force','--volumes',$id)) }
        catch { $failures += $id }
    }
    if ($network -match '^[a-f0-9]{64}$') {
        try { [void](Invoke-DrillDocker @('network','rm',$network)) }
        catch { $failures += $network }
    }
    if ($failures) { throw "本次演练仍有资源未清理 $project $failures" }
}
