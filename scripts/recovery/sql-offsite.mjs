// 仅由 sql-offsite.ps1 调用。按内容复用已认证的块，全部回读成功后才发布位点清单。
import { createCipheriv, createDecipheriv, createHash, randomBytes } from 'node:crypto';
import { lstat, mkdir, open, readdir, readFile } from 'node:fs/promises';
import { request } from 'node:https';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const [action, run, checkpoint, local] = process.argv.slice(2);
const { VF_SQL_BACKUP_URL: url, VF_SQL_BACKUP_TOKEN: token, VF_SQL_BACKUP_KEY: encoded,
  VF_SQL_BACKUP_CA_PEM: ca, VF_SQL_BACKUP_KEY_VERSION: expectedVersion } = process.env;
const chunkSize = 4 * 1024 * 1024;
const maxIndex = 16 * 1024 * 1024;
const key = Buffer.from(encoded ?? '', 'base64');
const root = fileURLToPath(new URL('../../', import.meta.url));
const dir = join(root, '.local', 'recovery', local ?? '', 'sql-log');
const point = 'checkpoints/' + checkpoint;
const indexName = run + '-' + checkpoint + '.index';
const hash = data => createHash('sha256').update(data).digest('hex');
const isRun = value => /^[a-z0-9][a-z0-9-]{0,30}$/.test(value);
function requireValid(ok, reason) {
  if (!ok) throw new Error(reason);
}

async function exchange(method, name, body) {
  return await new Promise((resolve, reject) => {
    const headers = { Authorization: 'Bearer ' + token };
    if (body) Object.assign(headers, { 'If-None-Match': '*', 'Content-Type': 'application/octet-stream',
      'Content-Length': body.length });
    const req = request(url + '/' + name, { method, headers, ca: ca || undefined,
      rejectUnauthorized: true, signal: AbortSignal.timeout(60000) }, async response => {
      try {
        const chunks = [];
        let length = 0;
        for await (const chunk of response) {
          length += chunk.length;
          requireValid(length <= maxIndex + 28, 'Object too large');
          chunks.push(chunk);
        }
        resolve({ status: response.statusCode, bytes: Buffer.concat(chunks) });
      } catch (error) { reject(error); }
    });
    req.on('error', reject);
    req.end(body);
  });
}

// 对象名绑定站点内的轮次与内容或位点。索引和数据使用同一标准 AEAD，每次新写使用随机 nonce。
function decryptObject(name, bytes) {
  requireValid(bytes.length >= 28, 'Truncated object');
  const decipher = createDecipheriv('aes-256-gcm', key, bytes.subarray(0, 12));
  decipher.setAAD(Buffer.from(name));
  decipher.setAuthTag(bytes.subarray(-16));
  return Buffer.concat([decipher.update(bytes.subarray(12, -16)), decipher.final()]);
}

async function readObject(name, optional = false) {
  const { status, bytes } = await exchange('GET', name);
  if (optional && status === 404) return null;
  requireValid(status === 200, 'Read failed (HTTP ' + status + ')');
  return decryptObject(name, bytes);
}

async function storeObject(name, plain) {
  let actual = await readObject(name, true);
  const reused = actual !== null;
  if (!reused) {
    const iv = randomBytes(12);
    const cipher = createCipheriv('aes-256-gcm', key, iv);
    cipher.setAAD(Buffer.from(name));
    const body = Buffer.concat([iv, cipher.update(plain), cipher.final(), cipher.getAuthTag()]);
    const { status } = await exchange('PUT', name, body);
    requireValid([200, 201, 204, 412].includes(status), 'Write failed (HTTP ' + status + ')');
    actual = await readObject(name);
  }
  requireValid(actual.equals(plain), 'Immutable object mismatch');
  return reused;
}

function inventory(id) {
  const base = 'checkpoints/' + id;
  return { fixed: ['snapshot.json', 'snapshot.sql', base + '/manifest.json', base + '/archive/checksums.sha256'],
    logPrefix: base + '/archive/' };
}
function validateNames(names, id) {
  const { fixed, logPrefix } = inventory(id);
  requireValid(new Set(names).size === names.length && names.length > fixed.length &&
    fixed.every(file => names.includes(file)) && names.every(file => fixed.includes(file) ||
      (file.startsWith(logPrefix) && /^[a-zA-Z0-9_][a-zA-Z0-9_-]*\.[0-9]{6}$/.test(file.slice(logPrefix.length)))),
    'Unexpected backup inventory');
}

function parseIndex(bytes, id) {
  const index = JSON.parse(bytes);
  requireValid(index.version === 1 && Array.isArray(index.files), 'Unsupported index');
  validateNames(index.files.map(f => f.name), id);
  for (const { hashes } of index.files) {
    requireValid(Array.isArray(hashes) && hashes.every(digest => typeof digest === 'string' &&
      /^[a-f0-9]{64}$/.test(digest)), 'Invalid content address');
  }
  const meta = index.point;
  if (meta !== undefined) requireValid(typeof meta.observedAt === 'string' && typeof meta.archivedAt === 'string' &&
    Date.parse(meta.observedAt) <= Date.parse(meta.archivedAt) &&
    typeof meta.keyVersion === 'string' && /^[A-Za-z0-9._-]{1,64}$/.test(meta.keyVersion), 'Invalid checkpoint metadata');
  return index;
}

// 未指定版本时可发现旧索引；显式指定后必须由认证过的索引证明版本相符。
function matchesVersion(index) {
  return !expectedVersion || index.point?.keyVersion === expectedVersion;
}

// 目录列表只用来发现候选名称。时间和密钥版本取自认证过的索引，不按文件名或最后上传时间挑最新。
async function catalog() {
  const items = [], rejected = [], seen = new Set(), cursors = new Set();
  let cursor = '';
  do {
    requireValid(!cursors.has(cursor) && cursors.size < 1000, 'Invalid catalog cursor');
    cursors.add(cursor);
    const page = await exchange('GET', '?indexes=1&cursor=' + encodeURIComponent(cursor));
    requireValid(page.status === 200, 'Catalog unavailable');
    const { indexes, next } = JSON.parse(page.bytes);
    requireValid(Array.isArray(indexes) && (next === null ||
      (typeof next === 'string' && next.length > 0 && next.length <= 1024)), 'Invalid catalog response');
    for (const name of indexes) {
      const match = /^([a-z0-9][a-z0-9-]{0,30})-([0-9]{6}-[0-9]{10})\.index$/.exec(name);
      requireValid(typeof name === 'string' && match && !seen.has(name), 'Unexpected or duplicate index');
      seen.add(name);
      const identity = { run: match[1], checkpoint: match[2] };
      // 只隔离单个缺失或不可认证的对象。网络、权限和分页故障仍须中止，避免误报完整目录。
      const { status, bytes } = await exchange('GET', name);
      if (status === 404) {
        rejected.push({ ...identity, reason: 'MISSING_INDEX' });
        continue;
      }
      requireValid(status === 200, 'Index unavailable');
      let index;
      try { index = parseIndex(decryptObject(name, bytes), identity.checkpoint); }
      catch {
        rejected.push({ ...identity, reason: 'INVALID_INDEX' });
        continue;
      }
      if (!matchesVersion(index)) {
        rejected.push({ ...identity, reason: 'KEY_VERSION_MISMATCH' });
        continue;
      }
      const meta = index.point;
      items.push({ ...identity, keyVersion: meta?.keyVersion ?? null,
        observedAt: meta?.observedAt ?? null, archivedAt: meta?.archivedAt ?? null });
    }
    cursor = next;
  } while (cursor);
  requireValid(items.length > 0, 'No usable backup index');
  items.sort((a, b) => (Date.parse(b.observedAt) || 0) - (Date.parse(a.observedAt) || 0) ||
    (Date.parse(b.archivedAt) || 0) - (Date.parse(a.archivedAt) || 0) || b.checkpoint.localeCompare(a.checkpoint));
  console.log(JSON.stringify({ indexes: items, rejected }));
}

async function transfer() {
  requireValid(token && url && key.length === 32 && key.toString('base64') === encoded,
    'Expected HTTPS endpoint, access token and base64-encoded 32-byte backup key');
  const endpoint = new URL(url);
  requireValid(endpoint.protocol === 'https:' && !endpoint.username && !endpoint.password &&
    !endpoint.search && !endpoint.hash && !url.endsWith('/') && !url.includes('\\'), 'Invalid backup endpoint');
  if (action === 'Catalog') return catalog();
  requireValid(isRun(run) && isRun(local) && /^[0-9]{6}-[0-9]{10}$/.test(checkpoint) &&
    ['Publish', 'Fetch'].includes(action), 'Invalid arguments');
  const publishing = action === 'Publish';
  const directories = ['.local', 'recovery', local, 'sql-log', 'checkpoints', checkpoint, 'archive'];
  let path = root;
  for (const [i, part] of directories.entries()) {
    path = join(path, part);
    if (!publishing && i >= 3) await mkdir(path, { mode: 0o700 });
    requireValid((await lstat(path)).isDirectory(), 'Unexpected directory or link');
  }
  const blockName = digest => run + '-' + digest + '.block';
  let blocks = 0, reused = 0, bytes = 0;
  let files;
  if (publishing) {
    const { fixed, logPrefix } = inventory(checkpoint);
    const logs = (await readdir(path)).filter(name => name !== 'checksums.sha256').sort();
    const names = fixed.concat(logs.map(log => logPrefix + log));
    validateNames(names, checkpoint);
    files = [];
    for (const name of names) {
      const file = join(dir, name);
      requireValid((await lstat(file)).isFile(), 'Not a regular file');
      const handle = await open(file, 'r');
      const hashes = [];
      try {
        for await (const data of handle.createReadStream({ highWaterMark: chunkSize, autoClose: false })) {
          const digest = hash(data);
          if (await storeObject(blockName(digest), data)) reused++;
          hashes.push(digest);
          bytes += data.length;
          blocks++;
        }
      } finally { await handle.close(); }
      files.push({ name, hashes });
    }
    const manifest = JSON.parse(await readFile(join(dir, point, 'manifest.json'), 'utf8'));
    // 老位点保持原索引字节，仍可幂等补传。
    const meta = manifest.observedAt ? { observedAt: manifest.observedAt, archivedAt: manifest.archivedAt,
      keyVersion: expectedVersion || 'default' } : undefined;
    const index = Buffer.from(JSON.stringify({ version: 1, files, point: meta }));
    requireValid(index.length <= maxIndex, 'Index too large');
    await storeObject(indexName, index);
  } else {
    const index = parseIndex(await readObject(indexName), checkpoint);
    requireValid(matchesVersion(index), 'Unexpected backup key version');
    files = index.files;
    for (const { name, hashes } of files) {
      const handle = await open(join(dir, name), 'wx', 0o600);
      try {
        for (const digest of hashes) {
          const data = await readObject(blockName(digest));
          requireValid(hash(data) === digest, 'Block checksum mismatch');
          await handle.writeFile(data);
          bytes += data.length;
          blocks++;
        }
      } finally { await handle.close(); }
    }
  }
  console.log(JSON.stringify({ action, run, checkpoint, files: files.length, bytes, blocks, reused }));
}

transfer().catch(error => {
  // 不输出请求头、响应正文、目标地址或密钥。
  console.error('Backup transfer failed: ' + (error.code ?? 'object validation or transport error'));
  process.exitCode = 1;
});
