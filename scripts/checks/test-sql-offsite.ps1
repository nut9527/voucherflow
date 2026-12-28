#Requires -Version 7.2
# 临时 HTTPS 对象库，仅绑定回环地址。测试证书、令牌与备份密钥均单独生成且不落盘。
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot '../lib/project-runtime.ps1')
$client = Join-Path $PSScriptRoot '../recovery/sql-offsite.ps1'
$server = @'
const https = require('node:https'), vault = new Map();
const load = name => Buffer.from(process.env[name], 'base64');
// 先只有这一个损坏对象，随后正常索引会分布在两页，损坏项仍留在第一页。
vault.set('/vault/check-0-000001-0000000001.index', Buffer.alloc(48));
https.createServer({ cert: load('VF_TEST_CERT'), key: load('VF_TEST_PRIVATE') }, async (req,res) => {
  function end(code, body) { res.writeHead(code); res.end(body); }
  const reader = req.headers.authorization === 'Bearer ' + process.env.VF_TEST_READER;
  if (!reader && req.headers.authorization !== 'Bearer ' + process.env.VF_SQL_BACKUP_TOKEN) return end(401);
  if (reader && req.method !== 'GET') return end(403);
  if (req.method === 'GET' && req.url.startsWith('/vault/?indexes=1&')) {
    const cursor = Number(new URL(req.url, 'https://localhost').searchParams.get('cursor'));
    const all = [...vault.keys()].filter(k => k.endsWith('.index')).sort().map(k => k.split('/').pop());
    return end(200, JSON.stringify({indexes: all.slice(cursor, cursor+2),
      next: cursor+2 < all.length ? String(cursor+2) : null}));
  }
  if (!/^\/vault\/check-[a-z0-9-]+\.(block|index)$/.test(req.url)) return end(400);
  if (req.method === 'GET') return vault.has(req.url) ? end(200, vault.get(req.url)) : end(404);
  if (req.method !== 'PUT' || req.headers['if-none-match'] !== '*') return end(403);
  if (vault.has(req.url)) return end(412);
  const data = [];
  for await (const chunk of req) data.push(chunk);
  const bytes = Buffer.concat(data);
  if (bytes.includes('CREATE TABLE') || bytes.includes('snapshot.sql')) return end(400);
  vault.set(req.url, bytes);
  end(201);
}).listen(8443, '0.0.0.0');
'@
$saved = @{}
foreach ($name in 'VF_SQL_BACKUP_URL','VF_SQL_BACKUP_TOKEN','VF_SQL_BACKUP_KEY','VF_SQL_BACKUP_CA_PEM',
    'VF_TEST_CERT','VF_TEST_PRIVATE','VF_TEST_READER','VF_SQL_BACKUP_KEY_VERSION') {
    $saved[$name] = [Environment]::GetEnvironmentVariable($name)
}
$vault = $null
$restoredRun = 'copy-' + [guid]::NewGuid().ToString('N').Substring(0,20)
$copyPath = Join-Path (Get-VfProjectRoot) ".local/recovery/$restoredRun"
if (Test-Path -LiteralPath $copyPath) { throw 'Expected a fresh destination.' }
$published = [Collections.Generic.List[object]]::new()
$rsa = [Security.Cryptography.RSA]::Create(2048)
try {
    $request = [Security.Cryptography.X509Certificates.CertificateRequest]::new('CN=localhost',$rsa,
        [Security.Cryptography.HashAlgorithmName]::SHA256,[Security.Cryptography.RSASignaturePadding]::Pkcs1)
    $names = [Security.Cryptography.X509Certificates.SubjectAlternativeNameBuilder]::new()
    $names.AddIpAddress([ipaddress]::Loopback)
    $request.CertificateExtensions.Add($names.Build())
    $cert = $request.CreateSelfSigned([DateTimeOffset]::UtcNow.AddMinutes(-1),[DateTimeOffset]::UtcNow.AddHours(1))
    $env:VF_SQL_BACKUP_CA_PEM = $cert.ExportCertificatePem()
    $env:VF_TEST_CERT = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes($cert.ExportCertificatePem()))
    $env:VF_TEST_PRIVATE = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes($rsa.ExportPkcs8PrivateKeyPem()))
    $env:VF_SQL_BACKUP_TOKEN = [guid]::NewGuid().ToString('N')
    $env:VF_TEST_READER = [guid]::NewGuid().ToString('N')
    $env:VF_SQL_BACKUP_KEY_VERSION = 'drill-v1'
    $env:VF_SQL_BACKUP_KEY = [Convert]::ToBase64String([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
    $vault = docker run --rm -d --pull=never --read-only --label voucherflow.offsite-test=true `
        -p 127.0.0.1::8443 -e VF_SQL_BACKUP_TOKEN -e VF_TEST_CERT -e VF_TEST_PRIVATE -e VF_TEST_READER `
        public.ecr.aws/docker/library/node:22.14.0-alpine node -e $server
    if ($LASTEXITCODE -or $vault -notmatch '^[a-f0-9]{64}$') { throw 'Could not start test vault.' }
    $binding = docker port $vault 8443/tcp
    if ($LASTEXITCODE -or $binding -notmatch '^127\.0\.0\.1:\d+$') { throw 'Unexpected test vault port.' }
    $env:VF_SQL_BACKUP_URL = "https://$binding/vault"
    $publish = {
        param($SourceRun,$PointId)
        if (!$published.Count) {
            $allDamagedRejected = $false
            try { $null = & $client -Action Catalog 2>$null }
            catch { $allDamagedRejected = $_.Exception.Message -like 'Cannot read the independent backup catalog*' }
            if (!$allDamagedRejected) { throw 'A catalog containing only a damaged index must fail.' }
        }
        $published.Add((& $client -Action Publish -Run $SourceRun -Checkpoint $PointId))
    }
    $retrieve = {
        param($SourceRun,$PointId)
        if ($published.Count -ne 3 -or $published[-1].checkpoint -ne $PointId -or $published[-1].reused -lt 2) {
            throw 'Missing automatic deliveries or snapshot reuse.'
        }
        $again = & $client -Action Publish -Run $SourceRun -Checkpoint $PointId
        if ($again.reused -ne $again.blocks) { throw 'A repeated upload wrote additional blocks.' }
        return $again
    }
    $report = & (Join-Path $PSScriptRoot 'test-sql-log-archive.ps1') -OnCheckpoint $publish -OnSealed $retrieve
    if (Test-Path -LiteralPath (Join-Path (Get-VfProjectRoot) ('.local/recovery/' + $report.offsite.run))) {
        throw 'The source archive still exists.'
    }
    # 只交给恢复进程只读凭据和解密密钥。源库、快照、归档、回执和原位点均不提供。
    $env:VF_SQL_BACKUP_TOKEN = $env:VF_TEST_READER
    $env:VF_TEST_PRIVATE = $null
    $env:VF_TEST_CERT = $null
    $env:VF_SQL_BACKUP_KEY_VERSION = $null
    $env:VF_TEST_READER = $null
    $response = pwsh -NoProfile -NonInteractive -File (Join-Path $PSScriptRoot 'test-independent-restore.ps1') -ToRun $restoredRun
    if ($LASTEXITCODE -ne 0) { throw 'Independent recovery drill failed.' }
    $remote = $response | ConvertFrom-Json
    if ($remote.checkpoint -ne $report.lastCheckpoint -or $remote.bytes -ne $report.offsite.bytes) {
        throw 'Remote catalog did not select the last committed recovery point.'
    }
    $remote | Add-Member -NotePropertyName repeatedBlocksReused -NotePropertyValue $report.offsite.reused
    $remote | Add-Member -NotePropertyName allDamagedRejected -NotePropertyValue $true
    $report.offsite = $remote
    $report
} finally {
    foreach ($name in $saved.Keys) { [Environment]::SetEnvironmentVariable($name,$saved[$name],'Process') }
    $rsa.Dispose()
    if ($cert) { $cert.Dispose() }
    if ($vault -match '^[a-f0-9]{64}$') {
        $null = docker stop -t 5 $vault
        if ($LASTEXITCODE) { throw 'Could not stop the isolated vault.' }
    }
    if (Test-Path -LiteralPath $copyPath) {
        $item = Get-Item -LiteralPath $copyPath -Force
        if ($item.FullName -ne $copyPath -or $item.Name -cnotmatch '^copy-[0-9a-f]{20}$' -or
            (($item.Attributes -bor $item.Parent.Attributes -bor $item.Parent.Parent.Attributes) -band [IO.FileAttributes]::ReparsePoint) -or
            @(Get-ChildItem -LiteralPath $copyPath -Force -Recurse -Attributes ReparsePoint).Count) {
            throw 'Unexpected remote recovery path.'
        }
        Remove-Item -LiteralPath $copyPath -Recurse -Force
    }
}
