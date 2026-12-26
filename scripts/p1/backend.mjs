import http from 'node:http';
import { monitorEventLoopDelay } from 'node:perf_hooks';
import { payload } from '../p0/fixture.mjs';

const codes = { claim: 202, result: 200, direct: 201, read: 200, redeem: 200, supplier: 202 };
const fixedPaths = {
    claim: '/api/campaigns/10001/claim', direct: '/api/campaigns/10002/claim',
    supplier: '/api/campaigns/10003/claim', read: '/api/me/vouchers/101', redeem: '/api/redemptions'
};
const counters = { lookup: 0, errors: 0, repeated: 0, claim: 0, result: 0, direct: 0, read: 0, redeem: 0, supplier: 0 };
const seen = new Set();
const delay = monitorEventLoopDelay({ resolution: 10 });
delay.enable();
function respond(res, status, data, extra = {}) {
    const body = JSON.stringify(data);
    res.writeHead(status, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store',
        'Content-Length': Buffer.byteLength(body), ...extra });
    res.end(body);
}
function handle(port, req, res) {
    const at = Date.now(), h = req.headers;
    req.resume();
    if (port === 8080 && req.url === '/p1/stats' && req.method === 'GET') {
        const { user, system } = process.cpuUsage();
        return respond(res, 200, { ...counters, cpuUs: user + system, loopMaxMs: delay.max / 1e6, at });
    }
    const lookup = /^\/api\/campaigns\/(1000[123])$/.exec(req.url);
    if (port === 8080 && lookup && req.method === 'GET') {
        counters.lookup++;
        const id = lookup[1];
        return respond(res, 200, { data: { id, status: 'ACTIVE', claimMode: id === '10001' ? 'QUEUED' : 'DIRECT',
            claimDispatch: 'SQL_INBOX' } });
    }
    const flow = h['x-p0-flow'], id = Number(h['x-p0-id']);
    const read = flow === 'read' || flow === 'result';
    const role = flow === 'claim' ? 8081 : flow === 'result' && process.env.RESULT_PORT === '8082' ? 8082 :
        flow === 'result' ? 8081 : 8080;
    const key = id.toString(16).padStart(12, '0');
    const claim = '/api/me/claims/00000000-0000-4000-8000-' + key;
    const path = flow === 'result' ? claim + '/wait?includeVoucher=true' : fixedPaths[flow];
    const hot = role !== 8080;
    if (!Object.hasOwn(codes, flow) || !Number.isSafeInteger(id) || id < 1 ||
            req.method !== (read ? 'GET' : 'POST') || req.url !== path || port !== role ||
            h['x-vf-route'] !== (hot ? 'hot' : 'normal') || !h['x-vf-request-id'] ||
            h.cookie !== 'SESSION=p1-synthetic' || (!read && h['x-csrf-token'] !== 'p1-csrf') ||
            (flow === 'result' && h['x-claim-ticket'] !== 'p0-fixture-' + id.toString(16).padStart(32, '0'))) {
        counters.errors++;
        return respond(res, 400, { code: 'INVALID_FIXTURE_REQUEST' });
    }
    const tag = flow + '-' + id;
    if (seen.has(tag)) counters.repeated++;
    seen.add(tag);
    counters[flow]++;
    const millis = value => value?.includes('.') ? Math.round(Number(value) * 1000) : Number(value);
    const ingress = millis(h['x-vf-gateway-at']);
    const send = () => respond(res, codes[flow], payload(flow, id), {
        'X-P0-Gateway': String(ingress), 'X-P0-Forward': String(millis(h['x-p0-dispatch'])),
        'X-P0-Backend': at, 'X-P0-Role': port, 'X-P0-Write': Date.now(),
        'X-P0-Accept': h['x-p0-age'] ? String(ingress - millis(h['x-p0-age'])) : '',
        'X-P0-Trace': h['x-vf-request-id']
    });
    if (flow === 'result') setTimeout(send, 25);
    else send();
}
const servers = [8080, 8081, 8082].map(port => {
    const server = http.createServer((req, res) => handle(port, req, res));
    server.keepAliveTimeout = 120000;
    return server.listen(port, '0.0.0.0');
});
process.on('SIGTERM', () => servers.forEach(s => s.close()));
