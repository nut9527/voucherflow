import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import http from 'node:http';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const script = fileURLToPath(new URL('./socket-peer.mjs', import.meta.url));

function frame(id, path, body = null, result = false) {
    const field = text => {
        const bytes = Buffer.alloc(2 + text.length);
        bytes.writeUInt16BE(text.length);
        bytes.write(text, 2, 'ascii');
        return bytes;
    };
    const start = Buffer.alloc(5), end = Buffer.alloc(4);
    start.writeInt32BE(id);
    start[4] = result ? 1 : 0;
    end.writeInt32BE(body?.length ?? -1);
    return Buffer.concat([start, field(path), Buffer.from([0, 0, 0, 1]), field('Cookie'),
        field('SESSION=private'), end, body ?? Buffer.alloc(0)]);
}

function peer(t, origin) {
    const child = spawn(process.execPath, [script, origin], { windowsHide: true });
    const done = once(child, 'close');
    let stderr = '';
    child.stderr.on('data', buf => { stderr += buf; });
    t.after(() => {
        if (child.exitCode == null) child.kill();
        assert.equal(stderr, '');
    });
    const stream = child.stdout[Symbol.asyncIterator]();
    let data = Buffer.alloc(0);
    async function take(size) {
        while (data.length < size) {
            const chunk = await stream.next();
            assert.equal(chunk.done, false, 'Unexpected EOF');
            data = Buffer.concat([data, chunk.value]);
        }
        const bytes = data.subarray(0, size);
        data = data.subarray(size);
        return bytes;
    }
    async function text() {
        return (await take((await take(2)).readUInt16BE())).toString('ascii');
    }
    async function reply() {
        const head = await take(28);
        const headers = {};
        for (let i = head.readInt32BE(24); i > 0; i--) headers[await text()] = await text();
        return { id: head.readInt32BE(), sent: Number(head.readBigInt64BE(4)),
            received: Number(head.readBigInt64BE(12)), status: head.readInt32BE(20),
            body: await take((await take(4)).readInt32BE()), headers };
    }
    return { stdin: child.stdin, ready: () => take(4), reply, done };
}

test('fragmented frames retain bodies and return timing, keep-alive and independent result connections',
    { timeout: 10000 }, async t => {
        const pending = Promise.withResolvers();
        const server = http.createServer((req, res) => {
            const parts = [];
            req.on('data', b => parts.push(b));
            req.once('end', () => {
                assert.equal(req.headers.cookie, 'SESSION=private');
                if (req.url === '/wait') { pending.resolve(res); return; }
                if (req.url === '/disconnect') { req.socket.destroy(); return; }
                if (req.url === '/redirect') {
                    res.writeHead(302, { location: '/unexpected' });
                    return res.end();
                }
                assert.equal(req.method, 'POST');
                assert.equal(req.url, '/claim?seq=1');
                res.writeHead(202, { 'X-VF-Route': 'hot', 'X-P0-Sequence': '1', 'X-P0-New': 'fake',
                    'Retry-After': '2', 'X-Claim-Ticket': 'private', 'Set-Cookie': 'SESSION=private' });
                res.end(Buffer.concat(parts));
            });
        });
        server.listen(0, '127.0.0.1');
        await once(server, 'listening');
        t.after(() => { server.close(); server.closeAllConnections(); });
        const p = peer(t, 'http://127.0.0.1:' + server.address().port);
        assert.equal((await p.ready()).readUInt32BE(), 0x56465031);
        const payload = Buffer.from('模拟消息\0原样');
        const bytes = frame(1, '/claim?seq=1', payload);
        const start = Date.now();
        p.stdin.write(bytes.subarray(0, 9));
        await new Promise(resolve => setTimeout(resolve, 20));
        p.stdin.write(bytes.subarray(9));
        const first = await p.reply();
        assert.equal(first.id, 1);
        assert.equal(first.status, 202);
        assert.deepEqual(first.body, payload);
        assert.ok(first.sent >= start && first.received >= first.sent);
        const h = first.headers;
        assert.equal(h['x-p0-new'], '1');
        assert.ok(+h['x-p0-socket-us'] >= 0);
        assert.ok(+h['x-p0-connect-us'] >= +h['x-p0-socket-us']);
        assert.ok(+h['x-p0-finish-us'] >= +h['x-p0-connect-us']);
        assert.ok(+h['x-p0-headers-us'] >= +h['x-p0-finish-us']);
        assert.equal(h['x-vf-route'], 'hot');
        assert.equal(h['x-p0-sequence'], '1');
        assert.equal(h['retry-after'], '2');
        assert.equal(h['set-cookie'], undefined);
        assert.equal(h['x-claim-ticket'], undefined);

        p.stdin.write(Buffer.concat([frame(2, '/wait', null, true), frame(3, '/claim?seq=1', Buffer.alloc(0))]));
        const fast = await p.reply();
        assert.equal(fast.id, 3);
        assert.equal(fast.headers['x-p0-new'], '0');
        assert.equal(fast.headers['x-p0-connect-us'], undefined);
        (await pending.promise).end('ok');
        const slow = await p.reply();
        assert.equal(slow.id, 2);
        assert.equal(slow.headers['x-p0-new'], '1');
        p.stdin.write(frame(4, '/redirect'));
        assert.equal((await p.reply()).status, 302);
        p.stdin.end(frame(5, '/disconnect'));
        const error = await p.reply();
        assert.equal(error.status, 0);
        assert.equal(error.body.length, 0);
        assert.deepEqual(await p.done, [0, null]);
    });

test('controlled claims use only the pre-opened sockets or a separate new connection', { timeout: 20000 }, async t => {
    const server = http.createServer((req, res) => {
        const warm = req.url === '/hot/p0-warm';
        const seq = req.socket.sequence = (req.socket.sequence ?? 0) + 1;
        res.writeHead(warm ? 404 : 202, { 'X-VF-Gateway-Sequence': seq });
        res.end();
    });
    server.listen(0, '127.0.0.1', 1024);
    await once(server, 'listening');
    t.after(() => { server.close(); server.closeAllConnections(); });
    const p = peer(t, 'http://127.0.0.1:' + server.address().port);
    await p.ready();
    function send(id, pool) {
        const bytes = frame(id, '/claim', Buffer.alloc(0));
        bytes[4] = pool;
        p.stdin.write(bytes);
        return p.reply();
    }
    const prepared = await send(1, 4);
    assert.equal(prepared.headers['x-p0-warm'], '256');
    assert.equal(prepared.headers['x-p0-runtime'], process.versions.node);
    for (let i = 0; i < 6; i++) {
        const fresh = i % 2 === 1;
        const response = await send(i + 2, fresh ? 3 : 2);
        assert.equal(response.headers['x-p0-new'], fresh ? '1' : '0');
        assert.equal(response.headers['x-vf-gateway-sequence'] === '1', fresh);
    }
    p.stdin.end();
    assert.deepEqual(await p.done, [0, null]);
});

test('invalid origins and truncated frames fail closed without disclosing input', { timeout: 10000 }, async t => {
    for (const origin of ['http://other.invalid:8080', 'http://127.0.0.1:65536', 'http://gateway:8080/path']) {
        const p = peer(t, origin);
        assert.deepEqual(await p.done, [2, null]);
    }
    const p = peer(t, 'http://gateway:8080');
    await p.ready();
    p.stdin.end(frame(1, '/wait').subarray(0, -1));
    assert.deepEqual(await p.done, [2, null]);
});
