import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { once } from 'node:events';
import { fixture } from './fixture.mjs';

async function client(t) {
    const server = fixture();
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const agent = new http.Agent({ keepAlive: true, maxSockets: 1 });
    t.after(() => {
        agent.destroy();
        server.close();
    });
    return (method, path, wait = '0', reuse = true, close = false) => new Promise((resolve, reject) => {
        const request = http.request({ host: '127.0.0.1', port: server.address().port,
            method, path, agent: reuse ? agent : false,
            headers: { 'X-P0-Wait-Ms': wait, ...(close ? { 'X-P0-Close': '1' } : {}) }
        }, response => {
            const chunks = [];
            response.on('data', chunk => chunks.push(chunk));
            response.once('error', reject);
            response.once('end', () => {
                const body = Buffer.concat(chunks);
                assert.equal(body.length, Number(response.headers['content-length']));
                resolve({ status: response.statusCode, body: JSON.parse(body), connection: response.headers.connection,
                    sequence: Number(response.headers['x-p0-sequence']),
                    accepted: Number(response.headers['x-p0-accept-ms']),
                    received: Number(response.headers['x-p0-receive-ms']),
                    written: Number(response.headers['x-p0-write-ms']) });
            });
        });
        request.once('error', reject);
        request.end(method === 'POST' ? '{"test":true}' : undefined);
    });
}

test('six flows return benchmark IDs, preserve socket timing and count only business requests', async t => {
    const send = await client(t);
    const health = await send('GET', '/health');
    assert.equal(health.body.ok, true);
    assert.equal(health.sequence, 1);
    const claim = await send('POST', '/claim/23');
    assert.equal(claim.status, 202);
    assert.equal(claim.body.id, 23);
    assert.equal(claim.body.message, '成功');
    assert.equal(claim.sequence, 2);
    assert.equal(claim.accepted, health.accepted);
    const result = await send('GET', '/result/23', '30');
    assert.equal(result.status, 200);
    assert.equal(result.body.id, 23);
    assert.equal(result.body.data.claimId, claim.body.data.claimId);
    assert.equal(result.body.data.voucher.id, result.body.data.voucherId);
    assert.equal(result.sequence, 3);
    assert.ok(result.accepted > 0 && result.accepted <= result.received);
    assert.ok(result.written - result.received >= 28);
    assert.equal((await send('POST', '/direct/2')).status, 201);
    assert.equal((await send('POST', '/redeem/3')).status, 200);
    assert.equal((await send('POST', '/supplier/4')).status, 202);
    const read = await send('GET', '/read/5', '0', false);
    assert.equal(read.status, 200);
    assert.equal(read.sequence, 1);
    const { body } = await send('GET', '/stats');
    assert.equal(body.requests, 6);
    assert.deepEqual(body.counts, { claim: 1, result: 1, direct: 1, read: 1, redeem: 1, supplier: 1 });
    assert.equal(body.connections, 2);
    assert.ok(body.activeConnections >= 1);
    assert.ok(body.cpu.userUs >= 0 && body.cpu.systemUs >= 0);
    assert.ok(body.eventLoop.maxMs >= 0 && body.eventLoop.p95Ms >= 0);
});

test('sampled connection close retires one socket and leaves subsequent keep-alive intact', async t => {
    const send = await client(t);
    assert.equal((await send('POST', '/claim/1')).sequence, 1);
    const sample = await send('POST', '/claim/2', '0', true, true);
    assert.equal(sample.connection, 'close');
    assert.equal(sample.sequence, 2);
    assert.equal((await send('POST', '/claim/3')).sequence, 1);
    assert.equal((await send('POST', '/claim/4')).sequence, 2);
    assert.equal((await send('GET', '/stats')).body.connections, 2);
});

test('wrong requests cannot masquerade as measured traffic', async t => {
    const send = await client(t);
    assert.equal((await send('GET', '/claim/1')).status, 405);
    assert.equal((await send('POST', '/claim/0')).status, 404);
    assert.equal((await send('GET', '/result/1', '501')).status, 400);
    assert.equal((await send('GET', '/result/1', '-1')).status, 400);
    assert.equal((await send('GET', '/other/1')).status, 404);
    assert.equal((await send('GET', '/stats')).body.requests, 0);
});
