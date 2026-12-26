import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { once } from 'node:events';
import { randomUUID } from 'node:crypto';
import { gateway, recoveryBudget } from './server.mjs';

async function fixture(t, options = {}) {
    const calls = [], tickets = new Map();
    const listen = async server => {
        server.listen(0, '127.0.0.1');
        await once(server, 'listening');
        t.after(() => { server.close(); server.closeAllConnections(); });
        return 'http://127.0.0.1:' + server.address().port;
    };
    function mock(role) {
        return http.createServer((req, res) => {
            calls.push({ role, path: req.url, headers: req.headers });
            req.resume();
            const meta = /^\/api\/campaigns\/(\d+)$/.exec(req.url);
            if (options.holdWait && req.url.endsWith('/wait')) return options.holdWait(res);
            if (options.holdClaim && req.url.endsWith('/claim')) return options.holdClaim(res);
            res.setHeader('Content-Type', 'application/json');
            if (meta) {
                const id = meta[1];
                res.end(JSON.stringify({ data: { id, status: 'ACTIVE',
                    claimMode: id === '1' ? 'DIRECT' : 'QUEUED',
                    claimDispatch: id === '2' ? 'SQL_INBOX' : 'BROKER' } }));
            } else if (req.url.endsWith('/claim')) {
                const claimId = randomUUID();
                tickets.set(claimId, role);
                res.statusCode = 202;
                res.setHeader('Retry-After', '1');
                res.end(JSON.stringify({ data: { claimId,
                    resultWaitUrl: '/api/me/claims/' + claimId + '/wait' } }));
            } else {
                res.setHeader('Set-Cookie', ['SESSION=fake; HttpOnly', 'OTHER=fake']);
                res.end(JSON.stringify({ role, path: req.url }));
            }
        });
    }
    const hotServer = mock('hot');
    const store = await listen(mock('normal')), hot = await listen(hotServer);
    const base = await listen(gateway({ store, hot, ...options }));
    function submit(id) {
        return fetch(base + '/api/campaigns/' + id + '/claim', { method: 'POST',
            headers: { Cookie: 'SESSION=fake', 'X-CSRF-TOKEN': 'fixture',
                'X-VF-Route': 'forged', 'X-Forwarded-For': 'example.invalid' } });
    }
    return { calls, tickets, submit, get: (path, headers) => fetch(base + path, { headers }),
        stopHot: () => { hotServer.close(); hotServer.closeAllConnections(); } };
}

test('listeners share one recovery rate, cooldown and four concurrent slots', () => {
    const memory = new SharedArrayBuffer(24);
    const left = recoveryBudget(5, memory), right = recoveryBudget(5, memory);
    left.blockUntil(2100);
    assert.equal(right.blocked(2099), true);
    assert.equal(right.blocked(2100), false);
    for (let i = 0; i < 4; i++) assert.ok(left.take(3000));
    assert.equal(right.take(3000), false);
    left.release();
    assert.ok(right.take(3000));
    right.release();
    assert.equal(left.take(3199), false);
    assert.ok(right.take(3200));
});

test('published metadata is coalesced and cookies and CSRF stay on the original request', async t => {
    const { submit, calls, tickets, get } = await fixture(t);
    const answers = await Promise.all(Array.from({ length: 12 }, () => submit(2)));
    assert.equal(calls.filter(c => c.path === '/api/campaigns/2').length, 1);
    assert.equal(calls[0].headers.cookie, undefined);
    assert.equal(calls[1].headers.cookie, 'SESSION=fake');
    assert.equal(calls[1].headers['x-csrf-token'], 'fixture');
    assert.equal(calls[1].headers['x-vf-route'], 'hot');
    assert.equal(calls[1].headers['x-forwarded-for'], '127.0.0.1');
    assert.equal(answers[0].headers.get('retry-after'), '1');
    const receipt = (await answers[0].json()).data;
    assert.equal(tickets.get(receipt.claimId), 'hot');
    const old = '/api/me/claims/' + receipt.claimId;
    assert.equal(receipt.statusUrl, '/hot' + old);
    for (const path of [old, receipt.statusUrl, receipt.resultWaitUrl, '/api/me/claims/by-campaign/2']) {
        const reply = await get(path + '?includeVoucher=true', { 'X-Claim-Ticket': 'fake' });
        assert.equal(reply.headers.get('x-vf-route'), 'hot');
        assert.equal((await reply.json()).path, path.replace(/^\/hot/, '') + '?includeVoucher=true');
        assert.equal(calls.at(-1).headers['x-claim-ticket'], 'fake');
    }
    assert.equal((await submit(1)).headers.get('x-vf-channel'), 'direct');
    const broker = await submit(3);
    assert.equal(broker.headers.get('x-vf-route'), 'normal');
    const { data } = await broker.json();
    assert.equal(data.statusUrl, undefined);
    const brokerWait = await get(data.resultWaitUrl);
    assert.equal(brokerWait.headers.get('x-vf-channel'), 'broker');
    assert.equal(brokerWait.headers.get('x-vf-route'), 'normal');
    const login = await get('/api/auth/csrf');
    assert.equal(login.headers.getSetCookie().length, 2);
    assert.equal((await get('/hot/api/admin/campaigns')).status, 404);
});

test('loss of the hot API never replays POST, and fallback reads are bounded', async t => {
    const { submit, calls, get, stopHot } = await fixture(t, { recoveryRate: 1 });
    const { data } = await (await submit(2)).json();
    stopHot();
    assert.equal((await submit(2)).status, 503);
    assert.equal((await get(data.statusUrl)).headers.get('x-vf-route'), 'recovery');
    assert.equal((await get(data.statusUrl)).status, 503);
    assert.equal((await submit(2)).status, 503);
    assert.equal(calls.filter(c => c.path.endsWith('/claim')).length, 1);
    assert.equal((await get('/api/me/vouchers')).status, 200);
});

test('single-entry rollback accepts already issued prefixed URLs', async t => {
    const { submit, get, calls } = await fixture(t, { routing: false });
    const { data } = await (await submit(2)).json();
    const result = await get('/hot' + data.resultWaitUrl);
    assert.equal((await result.json()).path, data.resultWaitUrl);
    assert.deepEqual(calls.map(c => c.role), ['normal', 'normal']);
});

test('prefix survives an empty cache and recovery can be turned off', async t => {
    const { get, stopHot, calls } = await fixture(t, { recoveryRate: 0 });
    const status = '/hot/api/me/claims/' + randomUUID();
    assert.equal((await get(status)).headers.get('x-vf-route'), 'hot');
    stopHot();
    assert.equal((await get(status)).status, 503);
    assert.equal(calls.length, 1);
});

test('a stalled name lookup never holds the original receipt query until DNS times out', async t => {
    const { get, calls } = await fixture(t, { hot: 'http://hot.invalid:8080', hotLookup() {} });
    const start = performance.now();
    const reply = await get('/hot/api/me/claims/' + randomUUID());
    assert.equal(reply.headers.get('x-vf-route'), 'recovery');
    assert.equal(reply.status, 200);
    assert.ok(performance.now() - start < 2000);
    assert.equal(calls.length, 1);
});

test('saturated wait pools leave store requests and new claims independent', async t => {
    const pending = [];
    const { get, submit, calls } = await fixture(t, {
        sockets: { normal: 1, normalWait: 1, hot: 1, receipt: 1, wait: 1, recovery: 1 },
        holdWait: res => pending.push(res)
    });
    const url = '/api/me/claims/' + randomUUID() + '/wait';
    const active = Promise.all([get(url), get('/hot' + url)]);
    const deadline = Date.now() + 2000;
    while (pending.length < 2 && Date.now() < deadline) await new Promise(r => setTimeout(r, 10));
    assert.equal(pending.length, 2);
    assert.equal((await get('/api/me/vouchers')).status, 200);
    const overloaded = await Promise.all([get('/hot' + url), get('/hot' + url)]);
    assert.deepEqual(overloaded.map(r => r.status), [503, 503]);
    assert.equal((await submit(2)).status, 202);
    for (const res of pending) res.end('{}');
    await active;
    assert.equal(calls.filter(c => c.path.endsWith('/wait')).length, 2);
});

test('a full POST pool cannot block recovery by campaign or by receipt', { timeout: 5000 }, async t => {
    let release;
    const held = new Promise(resolve => { release = resolve; });
    const { submit, get } = await fixture(t, {
        sockets: { normal: 1, normalWait: 1, hot: 1, receipt: 1, wait: 1, recovery: 1 },
        holdClaim: release
    });
    const submission = submit(2);
    const backend = await held;
    try {
        for (const path of ['/api/me/claims/by-campaign/2', '/hot/api/me/claims/' + randomUUID()]) {
            const response = await get(path);
            assert.equal(response.status, 200);
            assert.equal(response.headers.get('x-vf-route'), 'hot');
        }
    } finally {
        backend.end('{}');
        await submission;
    }
});
