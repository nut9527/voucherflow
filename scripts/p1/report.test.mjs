import test from 'node:test';
import assert from 'node:assert/strict';
import { summarize } from './report.mjs';

function sample(change = () => {}, fresh = 30) {
    const counts = { claim: 600, result: 600, direct: 30, read: 20, redeem: 10, supplier: 2 };
    const run = { seconds: 1, hotSeconds: 1, leadSeconds: 0, startMs: 0, peerMs: 0, backendMs: 0,
        resources: [], fresh, before: {}, after: { ...counts, errors: 0, repeated: 0, lookup: 0 } };
    const rows = [];
    for (const [flow, count] of Object.entries(counts)) {
        run.before[flow] = 0;
        for (let id = 1; id <= count; ++id) {
            const plannedUs = Math.floor((id - 1) * 1e6 / count) + (flow === 'result' ? 1000 : 0);
            const isNew = fresh && flow === 'claim' && id % 20 === 10;
            const peerMs = Math.floor(plannedUs / 1000);
            const row = { flow, id, plannedUs, dispatchUs: plannedUs, doneUs: plannedUs + 1000,
                peerMs, finishUs: 500, socketUs: 0, headersUs: 900, connectUs: isNew ? 100 : '',
                newSocket: +isNew, sequence: isNew ? 1 : 2, acceptMs: peerMs, gatewayMs: peerMs,
                forwardMs: peerMs, backendMs: peerMs + 1, writeMs: peerMs + 1, receivedMs: peerMs + 1,
                role: flow === 'claim' ? 8081 : flow === 'result' ? 8082 : 8080, valid: 1, trace: rows.length + 1 };
            change(row);
            rows.push(row);
        }
    }
    const csv = [Object.keys(rows[0]), ...rows.map(Object.values)].join('\n');
    return summarize(run, csv, 'nginx', 'host');
}

test('prewarmed and scheduled connections must agree with the peer and gateway', () => {
    for (const n of [0, 30]) {
        const s = sample(undefined, n);
        assert.equal(s.passed, true);
        assert.equal(s.flows.fresh.count, n);
        assert.equal(s.flows.reused.count, 600 - n);
    }
    assert.equal(sample(row => { if (row.id === 10) row.sequence = 2; }).valid, false);
    assert.equal(sample(row => { if (row.id === 10) row.connectUs = ''; }).valid, false);
});

test('misrouted, incomplete and duplicate responses invalidate the round', () => {
    assert.equal(sample(row => { if (row.flow === 'result') row.role = 8081; }).valid, false);
    assert.equal(sample(row => { row.trace = 'duplicate'; }).valid, false);
    assert.equal(sample(row => { row.forwardMs = ''; }).valid, false);
});

test('a fast upstream preparation cannot hide slow delivery', () => {
    const s = sample(row => { row.writeMs = row.backendMs = row.gatewayMs + 11; });
    assert.equal(s.valid, true);
    assert.equal(s.flows.claim.prepare.p95, 0);
    assert.equal(s.passed, false);
    assert.ok(s.missed.includes('claim gateway to backend P95 > 10 ms'));
});
