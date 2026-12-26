import http from 'node:http';
import { randomUUID } from 'node:crypto';
import { createHistogram, monitorEventLoopDelay } from 'node:perf_hooks';
import { pathToFileURL } from 'node:url';
import { BroadcastChannel, isMainThread, parentPort, Worker, workerData, threadId } from 'node:worker_threads';

const claim = /^\/api\/campaigns\/(\d{1,19})\/claim$/;
const recover = /^\/api\/me\/claims\/by-campaign\/(\d{1,19})$/;
const uuid = '[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}';
const result = new RegExp('^(/hot)?/api/me/claims/(' + uuid + ')(/wait)?$', 'i');
const hop = ['connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization',
    'te', 'trailer', 'transfer-encoding', 'upgrade', 'expect'];

function headersOf(source) {
    const headers = { ...source };
    for (const name of hop) delete headers[name];
    for (const name of Object.keys(headers)) {
        if (/^(x-vf-|x-forwarded-|forwarded$|x-real-ip$)/i.test(name)) delete headers[name];
    }
    return headers;
}

function remember(cache, key, value, limit) {
    if (cache.size >= limit) cache.delete(cache.keys().next().value);
    cache.set(key, value);
}

function readJson(stream) {
    return new Promise((resolve, reject) => {
        let data = '';
        stream.setEncoding('utf8');
        stream.on('data', chunk => {
            data += chunk;
            if (data.length > 65536) stream.destroy(new Error('Oversize response'));
        });
        stream.once('error', reject);
        stream.once('end', () => {
            try { resolve(JSON.parse(data)); } catch (error) { reject(error); }
        });
    });
}

// Only public, immutable routing metadata is cached. No cookies, tickets or inventory.
function campaignLookup(origin, workers) {
    const routes = new Map();
    const loading = new Map();
    const agent = new http.Agent({ keepAlive: true, maxSockets: Math.ceil(8 / workers) });
    async function load(id) {
        const response = await new Promise((resolve, reject) => {
            http.get(origin + '/api/campaigns/' + id, {
                agent, signal: AbortSignal.timeout(2000)
            }, resolve).on('error', reject);
        });
        if (response.statusCode !== 200) {
            response.resume();
            if (response.statusCode === 404 || response.statusCode === 400) return 'unknown';
            throw new Error('Route lookup unavailable');
        }
        const { data } = await readJson(response);
        if (String(data?.id) !== id || !['ACTIVE', 'DISABLED', 'ENDED'].includes(data.status))
            throw new Error('Invalid campaign metadata');
        const channel = data.claimMode === 'DIRECT' ? 'direct'
            : data.claimDispatch === 'SQL_INBOX' ? 'sql' : 'broker';
        remember(routes, id, channel, 4096);
        return channel;
    }
    return id => {
        if (routes.has(id)) return routes.get(id);
        if (loading.has(id)) return loading.get(id);
        if (loading.size >= Math.ceil(32 / workers)) throw new Error('Route lookup saturated');
        const lookup = load(id).finally(() => loading.delete(id));
        loading.set(id, lookup);
        return lookup;
    };
}

// One failure window, four concurrent recoveries and one token bucket across all listeners.
// The bucket stores the virtual completion time in units of 1/rate milliseconds.
export function recoveryBudget(rate, buffer = new SharedArrayBuffer(24)) {
    const state = new BigInt64Array(buffer);
    return {
        blockUntil(at) { Atomics.store(state, 0, BigInt(at)); },
        blocked(at) { return BigInt(at) < Atomics.load(state, 0); },
        release() { Atomics.sub(state, 1, 1n); },
        take(at) {
            if (!rate) return false;
            if (Atomics.add(state, 1, 1n) >= 4n) {
                this.release();
                return false;
            }
            const now = BigInt(at) * BigInt(rate);
            for (;;) {
                const before = Atomics.load(state, 2);
                const next = (before > now ? before : now) + 1000n;
                if (next > now + 1000n * BigInt(rate)) {
                    this.release();
                    return false;
                }
                if (Atomics.compareExchange(state, 2, before, next) === before) return true;
            }
        }
    };
}

const limits = { normal: 128, normalWait: 64, hot: 92, receipt: 4, wait: 96, recovery: 4 };

export function gateway({ store = 'http://app:8080', hot = 'http://claim-hot-api:8080',
    routing = true, recoveryRate = 12, cooldown = 2000, hotLookup, shared, workers = 1, timing = false,
    sockets = limits } = {}) {
    const lookup = campaignLookup(store, workers);
    const receipts = new Map();
    const budget = recoveryBudget(recoveryRate, shared);
    const peers = workers > 1 ? new BroadcastChannel('vf-receipts') : null;
    if (peers) peers.onmessage = ({ data }) => remember(receipts, data.id, data.channel, 65536);
    // Bound upstream sockets separately. Long waits must not occupy claim or store connections.
    const pools = Object.fromEntries(Object.entries(sockets)
        .map(([name, maxSockets]) => [name, new http.Agent({
            keepAlive: true, maxSockets: name === 'recovery' ? 4 : Math.ceil(maxSockets / workers),
            maxFreeSockets: Math.ceil(maxSockets / workers), family: 4
        })]));
    const stats = new Map();
    const server = http.createServer(async (req, res) => {
        const started = process.hrtime.bigint();
        const at = Date.now(), id = randomUUID();
        if (timing) {
            res.setHeader('X-VF-Gateway-Accept', req.socket.vfAccepted);
            res.setHeader('X-VF-Gateway-Sequence', ++req.socket.vfSequence);
            res.setHeader('X-VF-Gateway-Thread', threadId);
        }
        const path = req.url.split('?', 1)[0];
        const post = req.method === 'POST' && claim.exec(path);
        const byCampaign = req.method === 'GET' && recover.exec(path);
        const view = req.method === 'GET' && result.exec(path);
        let channel = 'other', route = 'normal';
        let url = req.url, closed = false, upstream;
        const labels = () => ({ 'x-vf-request-id': id, 'x-vf-gateway-at': String(at),
            'x-vf-route': route, 'x-vf-channel': channel });
        const fail = (status = 503) => {
            if (res.destroyed || res.writableEnded) return;
            if (res.headersSent) return res.destroy();
            req.resume();
            res.writeHead(status, { ...labels(), 'content-type': 'application/json; charset=utf-8',
                'cache-control': 'no-store', 'retry-after': '2' });
            res.end(JSON.stringify({ code: status === 404 ? 'NOT_FOUND' : 'SYSTEM_BUSY',
                message: status === 404 ? '未找到资源' : '服务繁忙，请稍后查询领取结果', traceId: id }));
        };
        res.once('close', () => {
            closed = true;
            if (!res.writableFinished) upstream?.destroy();
            const status = res.writableFinished ? res.statusCode : 499;
            const key = route + '/' + channel;
            if (!stats.has(key)) stats.set(key, { latency: createHistogram(), errors: 0, logged: 0 });
            const row = stats.get(key);
            const us = Math.max(1, Number((process.hrtime.bigint() - started) / 1000n));
            row.latency.record(us);
            if (status >= 400) row.errors++;
            // Do not stall all routes writing one multiline console message per queued timeout.
            if ((us >= 1000000 || (status >= 400 && (![409, 429].includes(status) || row.errors <= 5)))
                    && row.logged++ < 20)
                console.info('VF_GATEWAY_REQUEST', JSON.stringify({ id, at, route, channel, status, us }));
        });

        // Only failed reads may be replayed. A lost POST response can still represent a committed issue.
        function forward() {
            if (closed) return;
            if (route === 'recovery') {
                if (!budget.take(Date.now())) return fail();
                res.once('close', () => budget.release());
            }
            const target = route === 'hot' ? hot : store;
            const headers = headersOf(req.headers);
            Object.assign(headers, labels(), { 'x-forwarded-for': req.socket.remoteAddress });
            const queued = post && (channel === 'sql' || channel === 'broker');
            if (queued) headers['accept-encoding'] = 'identity';
            // A submitted claim must remain recoverable when every POST slot is occupied.
            const pool = view?.[3] && route !== 'recovery' ? (route === 'hot' ? 'wait' : 'normalWait')
                : route === 'hot' && !post ? 'receipt' : route;
            const agent = pools[pool];
            // One origin per pool. Node's built-in Agent otherwise allows an unbounded wait list.
            if (Object.values(agent.requests).some(list => list.length >= 2 * agent.maxSockets)) return fail();
            const outgoing = http.request(target, { path: url, method: req.method, headers,
                agent, lookup: route === 'hot' ? hotLookup : undefined });
            upstream = outgoing;
            // Include pool wait and DNS. Local congestion must not trip the hot API fault circuit.
            let timer = setTimeout(() => {
                fail();
                outgoing.destroy(new Error('Upstream pool deadline'));
            }, 1000).unref();
            outgoing.once('close', () => clearTimeout(timer));
            outgoing.once('socket', socket => {
                clearTimeout(timer);
                if (!socket.connecting) return;
                timer = setTimeout(() => outgoing.destroy(new Error('Upstream connect deadline')),
                    route === 'hot' ? 500 : 1000).unref();
                socket.once('connect', () => clearTimeout(timer));
            });
            outgoing.setTimeout(8000, () => outgoing.destroy());
            outgoing.once('error', () => {
                if (closed || res.headersSent) return fail();
                if (route === 'hot') {
                    budget.blockUntil(Date.now() + cooldown);
                    if (view || byCampaign) {
                        route = 'recovery';
                        return forward();
                    }
                }
                fail();
            });
            outgoing.once('response', async response => {
                const code = response.statusCode;
                const headers = { ...response.headers, ...labels() };
                for (const name of hop) delete headers[name];
                if (queued && code === 202) {
                    try {
                        const payload = await readJson(response);
                        const key = payload.data.claimId;
                        const statusUrl = '/api/me/claims/' + key;
                        if (!result.test(statusUrl)) throw new Error('Invalid claim ID');
                        remember(receipts, key, channel, 65536);
                        peers?.postMessage({ id: key, channel });
                        if (channel === 'sql') {
                            payload.data.statusUrl = '/hot' + statusUrl;
                            if (payload.data.resultWaitUrl) payload.data.resultWaitUrl = '/hot' + statusUrl + '/wait';
                        }
                        const body = JSON.stringify(payload);
                        headers['content-length'] = Buffer.byteLength(body);
                        headers['cache-control'] = 'no-store';
                        res.writeHead(code, headers);
                        res.end(body);
                    } catch { fail(); }
                    return;
                }
                response.on('error', () => res.destroy());
                res.writeHead(code, headers);
                response.pipe(res);
            });
            // HTTP/1 requests without a framed body need no stream pipeline. Preserve chunked bodies.
            if (route === 'recovery' || (!req.headers['transfer-encoding'] &&
                    (!req.headers['content-length'] || req.headers['content-length'] === '0'))) {
                req.resume();
                outgoing.end();
            } else req.pipe(outgoing);
        }

        try {
            if (view?.[1]) url = req.url.slice(4);
            else if (path.startsWith('/hot/')) return fail(404);
            if (!path.startsWith('/')) return fail(404);
            if (routing) {
                if (post || byCampaign) channel = await lookup(BigInt((post || byCampaign)[1]).toString());
                else if (view) channel = view[1] ? 'sql' : receipts.get(view[2]) ?? 'unknown';
                if (channel === 'sql') {
                    route = 'hot';
                    if (budget.blocked(Date.now())) {
                        if (post) return fail();
                        route = 'recovery';
                    }
                }
            }
            forward();
        } catch { fail(); }
    });
    server.keepAliveTimeout = 90000;
    const loopDelay = monitorEventLoopDelay({ resolution: 20 });
    loopDelay.enable();
    let connections = 0;
    server.on('connection', socket => {
        connections++;
        if (timing) {
            socket.vfAccepted = Date.now();
            socket.vfSequence = 0;
        }
    });
    const interval = setInterval(() => {
        console.info('VF_GATEWAY_IO', JSON.stringify({ threadId, connections, loopMaxMs: loopDelay.max / 1e6 }));
        connections = 0;
        loopDelay.reset();
        for (const [key, { latency, errors }] of stats) {
            console.info('VF_GATEWAY', JSON.stringify({ threadId, key, requests: latency.count, errors,
                p95Us: latency.percentile(95), p99Us: latency.percentile(99) }));
        }
        stats.clear();
    }, 15000).unref();
    server.on('close', () => {
        clearInterval(interval);
        loopDelay.disable();
        peers?.close();
        for (const pool of Object.values(pools)) pool.destroy();
    });
    return server;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
    const recoveryRate = Number(process.env.VF_GATEWAY_RECOVERY_RATE ?? 12);
    if (!Number.isInteger(recoveryRate) || recoveryRate < 0 || recoveryRate > 100)
        throw new Error('VF_GATEWAY_RECOVERY_RATE must be 0..100');
    const workers = Number(process.env.VF_GATEWAY_WORKERS ?? 1);
    if (!Number.isInteger(workers) || workers < 1 || workers > 8)
        throw new Error('VF_GATEWAY_WORKERS must be 1..8');
    if (workers > 1 && isMainThread) {
        const shared = new SharedArrayBuffer(24);
        const pool = Array.from({ length: workers }, () => new Worker(new URL(import.meta.url), { workerData: shared }));
        let ready = 0, stopping = false;
        for (const worker of pool) {
            worker.once('message', () => { if (++ready === workers) console.info('VF_GATEWAY_READY', workers); });
            worker.once('exit', () => { if (!stopping) process.exit(1); });
        }
        process.on('SIGTERM', () => {
            stopping = true;
            for (const worker of pool) worker.postMessage('close');
        });
    } else {
        const server = gateway({ routing: process.env.VF_GATEWAY_ROUTING !== 'false', recoveryRate,
            shared: workerData ?? undefined, workers, timing: process.env.VF_GATEWAY_TIMING === 'true' });
        server.listen({ port: 8080, host: '0.0.0.0', backlog: 4096, reusePort: workers > 1 }, () => {
            if (parentPort) parentPort.postMessage('ready');
            else console.info('VF_GATEWAY_READY', 1);
        });
        if (parentPort) parentPort.once('message', () => server.close());
        else process.on('SIGTERM', () => server.close());
    }
}
