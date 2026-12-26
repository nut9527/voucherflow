// Test-only HTTP/1.1 peer. Binary stdin/stdout match vfload.GatewayHttpPeer.
// Never log a frame, URL, header or exception from the isolated benchmark.
import http from 'node:http';
import { hrtime, stdin, stdout } from 'node:process';

const MAX_BODY = 1_048_576;
const TIMEOUT = 12_000;
const agents = [0, 1].map(() => new http.Agent({ keepAlive: true, maxFreeSockets: 4096 }));
// Separate measured claims from warm-up traffic, results and store operations.
const warmSockets = 256;
agents.push(new http.Agent({ keepAlive: true, maxSockets: warmSockets, maxFreeSockets: warmSockets }));
const timingNames = new Set(['x-p0-new', 'x-p0-socket-us', 'x-p0-connect-us', 'x-p0-finish-us', 'x-p0-headers-us']);
const invalid = () => process.exit(2);
const arg = process.argv[2];
if (process.argv.length !== 3 || (arg !== 'http://gateway:8080' &&
        !/^http:\/\/127\.0\.0\.1:[1-9]\d{0,4}$/.test(arg))) invalid();
const origin = URL.parse(arg);
if (!origin) invalid();

// DataOutputStream.writeUTF for visible ASCII is a uint16 byte length followed by the bytes.
// Request paths are already URL-encoded. Bodies are independent binary fields.
function frame(buffer, offset) {
    let pos = offset;
    function field() {
        if (buffer.length < pos + 2) return null;
        const size = buffer.readUInt16BE(pos);
        pos += 2;
        if (buffer.length < pos + size) return null;
        const value = buffer.toString('latin1', pos, pos + size);
        if (/[^\x20-\x7e]/.test(value)) invalid();
        pos += size;
        return value;
    }
    if (buffer.length < pos + 5) return;
    const id = buffer.readInt32BE(pos);
    const pool = buffer[pos + 4];
    pos += 5;
    const path = field();
    if (path == null || buffer.length < pos + 4) return;
    if (pool > 4 || !path.startsWith('/') || path.startsWith('//') || /[\\# ]/.test(path)) invalid();
    const count = buffer.readInt32BE(pos);
    pos += 4;
    if (count < 0 || count > 256) invalid();
    const headers = Object.create(null);
    for (let i = 0; i < count; i++) {
        const name = field();
        if (name == null) return;
        const value = field();
        if (value == null) return;
        (headers[name.toLowerCase()] ??= []).push(value);
    }
    if (buffer.length < pos + 4) return;
    const length = buffer.readInt32BE(pos);
    pos += 4;
    if (length < -1 || length > MAX_BODY) invalid();
    if (buffer.length < pos + length) return;
    const body = length < 0 ? null : buffer.subarray(pos, pos + length);
    return { id, pool, path, headers, body, next: pos + Math.max(0, length) };
}

function respond(id, sent, received, status, timings, response, body) {
    const fields = Object.entries(timings);
    const raw = response?.rawHeaders ?? [];
    for (let i = 0; i < raw.length; i += 2) {
        const name = raw[i].toLowerCase(), value = raw[i + 1];
        if (/^(?:x-vf-|x-p0-|retry-after$)/.test(name) && !timingNames.has(name) &&
                !/[^\x20-\x7e]/.test(value)) fields.push([name, value]);
    }
    let size = 32 + body.length;
    for (const [k, v] of fields) size += 4 + k.length + v.length;
    const out = Buffer.allocUnsafe(size);
    let pos = out.writeInt32BE(id);
    pos = out.writeBigInt64BE(BigInt(sent), pos);
    pos = out.writeBigInt64BE(BigInt(received), pos);
    pos = out.writeInt32BE(status, pos);
    pos = out.writeInt32BE(fields.length, pos);
    for (const pair of fields) {
        for (const value of pair) {
            pos = out.writeUInt16BE(value.length, pos);
            pos += out.write(value, pos, 'ascii');
        }
    }
    pos = out.writeInt32BE(body.length, pos);
    body.copy(out, pos);
    if (!stdout.write(out)) stdin.pause();
}

let pending = 0, ended = false;
function drain() {
    if (ended && !pending) for (const agent of agents) agent.destroy();
}

// The gateway rejects unknown /hot/ paths locally. A completed response increments its
// per-socket sequence without invoking an API or creating a claim.
async function prepare(id) {
    pending++;
    const sent = Date.now();
    const open = () => new Promise((resolve, reject) => {
        const req = http.get(new URL('/hot/p0-warm', origin), {
            agent: agents[2], family: 4, signal: AbortSignal.timeout(TIMEOUT)
        }, res => {
            res.resume();
            res.once('error', reject);
            res.once('end', () => res.statusCode === 404 && res.headers['x-vf-gateway-sequence'] === '1'
                ? resolve() : reject());
        });
        req.once('error', reject);
    });
    try {
        await Promise.all(Array.from({ length: warmSockets }, open));
        await new Promise(resolve => setImmediate(resolve));
        const count = Object.values(agents[2].freeSockets).flat().length;
        respond(id, sent, Date.now(), 200, {
            'x-p0-warm': String(count), 'x-p0-runtime': process.versions.node
        }, null, Buffer.alloc(0));
    } catch {
        respond(id, sent, Date.now(), 0, {}, null, Buffer.alloc(0));
    } finally {
        pending--;
        drain();
    }
}

function send({ id, path, pool, headers, body }) {
    if (pool === 4) return prepare(id);
    pending++;
    const timings = {};
    const sent = Date.now(), start = hrtime.bigint();
    const elapsed = () => String((hrtime.bigint() - start) / 1000n);
    let done = false, timer;
    function finish(response, payload = Buffer.alloc(0)) {
        if (done) return;
        done = true;
        clearTimeout(timer);
        respond(id, sent, Date.now(), response?.statusCode ?? 0, timings, response, payload);
        pending--;
        drain();
    }
    const req = http.request({
        hostname: origin.hostname, port: origin.port || 80, family: 4, agent: pool === 3 ? false : agents[pool],
        method: body === null ? 'GET' : 'POST', path, headers
    });
    // An absolute deadline includes waiting for a socket, connecting and reading the body.
    timer = setTimeout(() => { req.destroy(); finish(); }, TIMEOUT);
    req.once('socket', socket => {
        timings['x-p0-socket-us'] = elapsed();
        timings['x-p0-new'] = socket.connecting ? '1' : '0';
        if (socket.connecting) socket.once('connect', () => { timings['x-p0-connect-us'] = elapsed(); });
    });
    req.once('finish', () => { timings['x-p0-finish-us'] = elapsed(); });
    req.once('error', () => finish());
    req.once('response', res => {
        timings['x-p0-headers-us'] = elapsed();
        const chunks = [];
        let bytes = 0;
        res.on('data', chunk => {
            bytes += chunk.length;
            if (bytes > MAX_BODY) { res.destroy(); return finish(); }
            chunks.push(chunk);
        });
        res.once('error', () => finish());
        res.once('aborted', () => finish());
        res.once('end', () => finish(res, chunks.length === 1 ? chunks[0] : Buffer.concat(chunks, bytes)));
    });
    req.end(body);
}

let tail = Buffer.alloc(0);
stdout.on('error', invalid);
stdout.on('drain', () => stdin.resume());
stdin.on('error', invalid);
stdin.on('data', chunk => {
    const input = tail.length ? Buffer.concat([tail, chunk]) : chunk;
    let pos = 0;
    try {
        for (let request; (request = frame(input, pos)); pos = request.next) send(request);
    } catch { invalid(); }
    tail = input.subarray(pos);
});
stdin.once('end', () => {
    if (tail.length) invalid();
    ended = true;
    drain();
});
stdout.write(Buffer.from('VFP1'));
