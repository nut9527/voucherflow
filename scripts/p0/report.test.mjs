import { test } from 'node:test';
import assert from 'node:assert/strict';
import { summarize } from './report.mjs';

const header = 'flow,id,plannedUs,dispatchUs,sentUs,peerSentMs,socketUs,connectUs,finishUs,headersUs,peerReceivedMs,completedUs,sequence,acceptMs,receiveMs,writeMs,status,valid,bytes,error';
const rates = { claim: 20, result: 20, direct: 30, read: 20, redeem: 10, supplier: 2 };

function sample() {
    const before = { requests: 600, counts: {}, connections: 12, cpu: { userUs: 7000, systemUs: 1000 } };
    const after = { requests: 600, counts: {}, connections: 21, cpu: { userUs: 11000, systemUs: 2000 } };
    const run = { rate: 20, seconds: 2, startMs: 10000, peerOffsetMs: 3, serverOffsetMs: -8,
        clockErrorMs: 1, endPeerOffsetMs: 4, endServerOffsetMs: -8, endClockErrorMs: 2, before, after };
    const rows = {};
    for (const [flow, rate] of Object.entries(rates)) {
        before.counts[flow] = 100;
        after.counts[flow] = 100 + 2 * rate;
        after.requests += 2 * rate;
        const code = { claim: 202, direct: 201, supplier: 202 }[flow] ?? 200;
        rows[flow] = Array.from({ length: 2 * rate }, (_, i) => {
            const ms = 5 + Math.floor(i * 1000 / rate) + (flow === 'result' ? 70 : 0);
            // Peer clock is 3 ms fast, server clock is 8 ms slow.
            return [flow, i + 1, ms * 1000, ms * 1000 + 100, ms * 1000 + 200, 10003 + ms,
                50, i === 0 ? 150 : '', 300, 3500, 10007 + ms, (ms + 5) * 1000, i + 1,
                9992 + ms, 9993 + ms, 9995 + ms, code, 1, 500, ''];
        });
    }
    const report = () => summarize(run, [header, ...Object.values(rows).flat().map(row => row.join(','))]);
    return { rows, run, report };
}

test('offsets, nearest-rank distributions, pairing, fixture deltas and result tail', async () => {
    const { report } = sample();
    const result = await report();
    assert.deepEqual(result.reasons, []);
    assert.equal(result.passed, true);
    assert.equal(result.server.requests, 204);
    assert.equal(result.server.cpuMs, 5);
    assert.equal(result.server.connections, 9);
    assert.equal(result.clock.peerDriftMs, 1);
    assert.deepEqual(result.store.bySecond, [62, 62]);
    assert.equal(result.pairing.matched, 40);
    const { claim, result: read } = result.flows;
    assert.equal(claim.timings.dispatch.p50Ms, .1);
    assert.equal(claim.timings.tcp.p95Ms, .1);
    assert.equal(claim.timings.toServer.p95Ms, 1);
    assert.equal(claim.timings.serverWait.p99Ms, 2);
    assert.equal(claim.timings.responseTransfer.maxMs, 1);
    assert.equal(claim.connections.new.count, 1);
    assert.equal(claim.connections.reused.count, 39);
    assert.equal(claim.connections.reused.tcp.samples, 0);
    assert.equal(claim.connections.reused.tcp.p95Ms, null);
    assert.equal(read.late, 1);
    assert.equal(result.server.arrivals.result.late, 1);
    assert.deepEqual(result.server.arrivals.store.bySecond, [62, 62]);
    assert.deepEqual(read.outsideTolerance, []);
    assert.deepEqual(read.bySecond, [19, 20]);
    assert.equal(read.timings.claimToResult.p99Ms, 75);
});

test('a drained queue still fails when queries fall behind the planned rate', async () => {
    const { rows, report } = sample();
    rows.result[0][5] += 1000;
    const result = await report();
    assert.equal(result.flows.result.valid, 40);
    assert.deepEqual(result.flows.result.outsideTolerance, [0]);
    assert.deepEqual(result.server.arrivals.result.bySecond, [19, 20]);
    assert.equal(result.passed, false);
    assert.ok(result.reasons.includes('result: per-second deviation exceeds 5%'));
});

test('paired but unplanned request ids cannot replace planned ids', async () => {
    const { rows, report } = sample();
    rows.claim[0][1] = rows.result[0][1] = 41;
    assert.equal((await report()).passed, false);
});

test('the real peer send second drives both rates and the 5% threshold is inclusive', async () => {
    const { rows, report } = sample();
    rows.claim[0][5] += 1000;
    for (let i = 0; i < 3; i++) rows.direct[i][5] += 1000;
    assert.equal((await report()).passed, true);
    rows.claim[1][5] += 1000;
    rows.direct[3][5] += 1000;
    const result = await report();
    assert.equal(result.passed, false);
    assert.deepEqual(result.flows.claim.bySecond, [18, 22]);
    assert.deepEqual(result.store.outsideTolerance, [0, 1]);
    rows.claim[2][5] = 12003;
    assert.equal((await report()).flows.claim.late, 1);
});

test('missing, duplicate, mismatched, invalid and disconnected requests fail independently', async () => {
    const { rows, report, run } = sample();
    rows.result[0][1] = 41;
    rows.result[1][1] = 3;
    rows.result[2] = ['result', 3, 80000, 0, 0, '', '', '', '', '', '', 0, '', '', '', '', 0, 0, 0, 'result_queue_timeout'];
    rows.claim[0][16] = 0;
    rows.claim[1][17] = 0;
    rows.supplier.pop();
    run.after.counts.direct--;
    const result = await report();
    assert.equal(result.passed, false);
    assert.equal(result.flows.result.notSent, 1);
    assert.equal(result.flows.result.timings.dispatch.samples, 39);
    assert.equal(result.flows.result.duplicates, 1);
    assert.equal(result.flows.claim.transportFailed, 1);
    assert.equal(result.flows.claim.invalid, 1);
    assert.equal(result.store.notSent, 1);
    assert.equal(result.pairing.missingResults, 2);
    assert.equal(result.pairing.orphanResults, 1);
    assert.ok(result.reasons.includes('direct: fixture receive count mismatch'));
});

test('new and reused delays are bucketed by sequence, unavailable socket events stay absent', async () => {
    const { rows, report } = sample();
    rows.claim[0][14] += 500;
    rows.claim[1][14] += 499;
    rows.claim[2][14] += 600;
    for (const row of rows.claim) row.fill('', 6, 10);
    const { flows: { claim } } = await report();
    assert.equal(claim.timings.socket.samples, 0);
    assert.equal(claim.timings.toServer.p95Ms, 500);
    assert.equal(claim.connections.new.over500, 1);
    assert.equal(claim.connections.reused.over500, 1);
    assert.equal(claim.connections.reused.toAccept.samples, 0);
});
