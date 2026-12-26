// P0 transport calibration. No persistence, sessions or external calls.
import http from 'node:http';
import { monitorEventLoopDelay } from 'node:perf_hooks';
import { pathToFileURL } from 'node:url';

const route = /^\/(claim|result|direct|read|redeem|supplier)\/([1-9]\d*)$/;
const status = { claim: 202, result: 200, direct: 201, read: 200, redeem: 200, supplier: 202 };
const issuedAt = '2026-12-16T00:00:00.000Z';

// Approximate the application's ApiResponse, Receipt, ClaimResultView and VoucherDtos.Detail.
export function payload(kind, id) {
    const key = id.toString(16).padStart(32, '0');
    const orderId = String(2000000 + id), voucherId = String(3000000 + id);
    const claimId = '00000000-0000-4000-8000-' + key.slice(-12);
    let data;
    switch (kind) {
        case 'claim':
            data = { claimId, status: 'QUEUED', ticket: 'p0-fixture-' + key,
                statusUrl: '/hot/api/me/claims/' + claimId,
                resultWaitUrl: '/hot/api/me/claims/' + claimId + '/wait' };
            break;
        case 'read':
        case 'result': {
            const voucher = { id: voucherId, orderId, campaignId: '10001', campaignName: '夏日饮品兑换券',
                status: 'UNUSED', issuedAt, expiresAt: '2027-01-01T00:00:00.000Z', usedAt: null,
                storeId: '101', storeName: '测试门店', redeemableItem: '指定饮品一杯',
                usageRules: '限本人在有效期内到指定门店兑换一次。', redemptionCode: 'P0-' + key };
            data = kind === 'read' ? voucher : {
                claimId, status: 'FULFILLED', orderId, voucherId, reason: null, voucher
            };
            break;
        }
        case 'redeem':
            data = { id: String(id), voucherId, operatorId: '1', createdAt: issuedAt,
                replayed: false, storeId: '101' };
            break;
        default:
            data = { orderId, campaignId: '10001', replayed: false,
                fulfillmentStatus: kind === 'supplier' ? 'PENDING' : 'FULFILLED',
                voucherId: kind === 'supplier' ? null : voucherId };
    }
    return { id, code: 'OK', message: '成功', data, traceId: key };
}

export function fixture() {
    const start = performance.now(), cpuStart = process.cpuUsage();
    const loop = monitorEventLoopDelay({ resolution: 10 });
    loop.enable();
    const counts = Object.fromEntries(Object.keys(status).map(k => [k, 0]));
    let connections = 0, activeConnections = 0, requests = 0;
    const server = http.createServer((req, res) => {
        const received = Date.now(), socket = req.socket, sequence = ++socket.p0Sequence;
        req.resume();
        // Retire this connection after the sampled response. The next request opens a new one.
        if (req.headers['x-p0-close'] === '1') res.setHeader('Connection', 'close');
        function reply(code, object) {
            const body = JSON.stringify(object);
            res.writeHead(code, {
                'Content-Type': 'application/json; charset=utf-8',
                'Content-Length': Buffer.byteLength(body),
                'Cache-Control': 'no-store',
                'X-P0-Sequence': sequence,
                'X-P0-Accept-Ms': socket.p0Accepted,
                'X-P0-Receive-Ms': received,
                'X-P0-Write-Ms': Date.now()
            });
            res.end(body);
        }
        if (req.method === 'GET' && req.url === '/health') return reply(200, { ok: true });
        if (req.method === 'GET' && req.url === '/stats') {
            const { user, system } = process.cpuUsage(cpuStart);
            return reply(200, { requests, connections, activeConnections, counts,
                cpu: { userUs: user, systemUs: system },
                eventLoop: { maxMs: loop.max / 1e6, p95Ms: loop.percentile(95) / 1e6 },
                uptimeMs: Math.round(performance.now() - start) });
        }
        const match = route.exec(req.url);
        if (!match) return reply(404, { error: 'path' });
        const kind = match[1], id = Number(match[2]);
        const method = kind === 'result' || kind === 'read' ? 'GET' : 'POST';
        if (req.method !== method) return reply(405, { error: 'method' });
        if (!Number.isSafeInteger(id)) return reply(400, { error: 'id' });
        const wait = kind === 'result' ? req.headers['x-p0-wait-ms'] ?? '0' : '0';
        if (!/^\d{1,3}$/.test(wait) || Number(wait) > 500) return reply(400, { error: 'wait' });
        counts[kind]++;
        requests++;
        const write = () => reply(status[kind], payload(kind, id));
        if (Number(wait) === 0) return write();
        const timer = setTimeout(write, Number(wait));
        res.once('close', () => clearTimeout(timer));
    });
    server.keepAliveTimeout = 120000;
    server.on('connection', socket => {
        socket.p0Accepted = Date.now();
        socket.p0Sequence = 0;
        connections++;
        activeConnections++;
        socket.once('close', () => activeConnections--);
    });
    server.once('close', () => loop.disable());
    return server;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
    const server = fixture();
    server.listen({ host: process.env.HOST ?? '127.0.0.1', port: Number(process.env.PORT ?? 8080),
        backlog: 4096 }, () => console.log('VF_P0_READY', server.address().port));
    process.once('SIGTERM', () => server.close());
    process.once('SIGINT', () => server.close());
}
