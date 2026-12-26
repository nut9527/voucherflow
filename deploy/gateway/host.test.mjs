import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import http from 'node:http';
import { createInterface } from 'node:readline';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const script = fileURLToPath(new URL('./host.mjs', import.meta.url));
const id = '01111111-2222-3333-4444-555555555555';

async function backend(t, role) {
    const listener = http.createServer((request, response) => {
        request.resume();
        response.setHeader('content-type', 'application/json');
        if (request.url === '/api/campaigns/9') {
            response.end(JSON.stringify({ data: {
                id: 9, status: 'ACTIVE', claimMode: 'QUEUED', claimDispatch: 'SQL_INBOX'
            } }));
        } else if (request.url === '/api/campaigns/9/claim') {
            response.statusCode = 202;
            response.end(JSON.stringify({ data: { role, claimId: id, resultWaitUrl: '/api/me/claims/' + id + '/wait' } }));
        } else {
            response.end(JSON.stringify({ role, path: request.url, method: request.method }));
        }
    });
    listener.listen(0, '127.0.0.1');
    await once(listener, 'listening');
    t.after(() => {
        listener.close();
        listener.closeAllConnections();
    });
    return listener.address().port;
}

test('isolated host listener routes both loopback APIs and drains on stdin EOF', { timeout: 15000 }, async t => {
    const store = await backend(t, 'store');
    const hot = await backend(t, 'hot');
    const child = spawn(process.execPath, [script, '--bench', String(store), String(hot)], { windowsHide: true });
    const done = once(child, 'exit');
    t.after(() => {
        if (child.exitCode === null) child.kill();
    });
    const lines = createInterface({ input: child.stdout });
    const [ready] = await once(lines, 'line');
    assert.match(ready, /^VF_HOST_GATEWAY_READY [1-9]\d*$/);
    const base = 'http://127.0.0.1:' + ready.split(' ')[1];
    const standard = await fetch(base + '/api/me/vouchers');
    assert.equal((await standard.json()).role, 'store');
    assert.equal(standard.headers.get('x-vf-route'), 'normal');
    assert.ok(Number(standard.headers.get('x-vf-gateway-accept')) > 0);
    const submit = await fetch(base + '/api/campaigns/9/claim', { method: 'POST' });
    assert.equal(submit.status, 202);
    assert.equal(submit.headers.get('x-vf-route'), 'hot');
    const { data } = await submit.json();
    assert.equal(data.role, 'hot');
    assert.equal(data.resultWaitUrl, '/hot/api/me/claims/' + id + '/wait');
    const result = await fetch(base + data.resultWaitUrl + '?includeVoucher=true');
    assert.deepEqual(await result.json(), {
        role: 'hot', path: '/api/me/claims/' + id + '/wait?includeVoucher=true', method: 'GET'
    });
    child.stdin.end();
    assert.deepEqual(await done, [0, null]);
});

test('host listener rejects nonlocal upstream arguments before binding', { timeout: 10000 }, async () => {
    const child = spawn(process.execPath, [script, '--bench', 'http://other.invalid:8080', '8082'], {
        windowsHide: true, stdio: 'ignore'
    });
    const [code] = await once(child, 'exit');
    assert.notEqual(code, 0);
});
