import { test } from 'node:test';
import assert from 'node:assert/strict';
import { resultTraffic, timeline } from './routing-report.mjs';

test('result traffic subtracts warmup, stops before probes and requires both samples', () => {
    const point = (relativeMs, n) => ({ relativeMs, metrics: { processCpuMs: n, jitMs: 2 * n,
        redisCommands: { byType: { HGETALL: { started: 3 * n }, EXISTS: { started: n } } } } });
    const points = [point(-1850, 1), point(-850, 2), point(9000, 50), point(12150, 102), point(40150, 650)];
    assert.deepEqual(resultTraffic(points), { fromMs: -850, throughMs: 12150, cpuMs: 100, jitMs: 200,
        redis: { HGETALL: 300, EXISTS: 100, EVALSHA: 0, GET: 0 } });
    assert.equal(resultTraffic(points.slice(2)), null);
    assert.equal(resultTraffic(points.slice(0, 3)), null);
});

const base = 'flow,requestId,status,socketRequest,gatewayMs,appMs,acceptedSocketMs,peerSentMs,peerReceivedMs,responseMs';

test('read latency groups by planned second and excludes uncertain or missing commits', () => {
    const report = timeline([
        base + ',plannedMs,firstQueryMs,issueCommitUpperMs,detailMs',
        'queued,a,202,2,1500,1510,1500,1500,1520,1521,1999,2100,2099,2120',
        'queued,b,202,2,2100,2110,2100,2100,2120,2121,2000,2200,2200,2240',
        'queued,c,202,2,2100,2110,2100,2100,2120,2121,2001,2201,,2291'
    ].join('\n'), 3000, null, 1000);
    const seconds = report.queryByPlannedSecond;
    assert.equal(seconds[0].alreadyCommitted.p95Ms, 20);
    assert.equal(seconds[1].alreadyCommitted.samples, 0);
    assert.equal(seconds[1].alreadyCommitted.p95Ms, null);
    assert.equal(seconds[1].firstGetToDetail.p95Ms, 90);
});

test('connection plans check identity, not just matching new connection totals', () => {
    const plan = { warmSockets: 256, nodeVersion: '22.14.0', freshPerSecond: 30 };
    const header = base + ',claimIndex,plannedNew,peerNew,peerSocketUs,peerConnectUs';
    const row = (index, actual) => {
        const expected = Number(index % 20 === 9);
        const fresh = actual ?? expected;
        return `queued,x,202,${fresh ? 1 : 2},1100,1110,1080,1000,1120,1121,${index},${expected},${fresh},20,${fresh ? 200 : ''}`;
    };
    const lines = Array.from({ length: 6000 }, (_, i) => row(i));
    const verify = () => timeline([header, ...lines].join('\n'), 2000, plan).plan;
    assert.equal(verify().verified, true);
    lines[9] = row(9, 0);
    lines[10] = row(10, 1);
    const swapped = verify();
    assert.deepEqual(swapped.freshBySecond, Array(10).fill(30));
    assert.equal(swapped.verified, false);
    assert.equal(swapped.mismatches, 2);
    lines[10] = row(9);
    assert.equal(verify().unique, 5999);
});

test('sustained plan requires all 36000 identities and all 60 seconds of socket evidence', () => {
    const plan = { warmSockets: 256, nodeVersion: '22.14.0', freshPerSecond: 0 };
    const header = base + ',claimIndex,plannedNew,peerNew,peerSocketUs,peerConnectUs';
    const lines = Array.from({ length: 36000 }, (_, i) =>
        `queued,x,202,2,1100,1110,1080,1000,1120,1121,${i},0,0,20,`);
    const check = () => timeline([header, ...lines].join('\n'), 62000, plan, 1000, 60).plan;
    assert.deepEqual(check().freshBySecond, Array(60).fill(0));
    assert.equal(check().verified, true);
    lines[35999] = lines[35998];
    assert.equal(check().verified, false);
    lines.length = 6000;
    assert.equal(check().verified, false);
});

test('Java history keeps missing epochs absent, negative skew visible and failures in scope', () => {
    const report = timeline([
        base,
        'queued,private-id,202,1,1501,1500,1500,1000,1523,1524',
        'queued,another,503,2,1600,,,1100,1620,1621',
        'queued,missing,0,,,,,0,0,2300',
        'redeem,store,200,1,1802,1800,1800,1000,1823,1824'
    ].join('\n'), 1600);
    assert.equal(report.all.requests, 3);
    assert.equal(report.fresh.peerToGateway.over500, 1);
    assert.equal(report.reused.peerToGateway.over500, 0);
    assert.equal(report.unknown.requests, 1);
    assert.equal(report.gatewayAfterWindow, 1);
    assert.equal(report.status503, 1);
    assert.equal(report.missingHttp, 1);
    assert.equal(report.missingApp, 2);
    assert.equal(report.all.gatewayToApp.p95Ms, -1);
    assert.equal(report.all.tcp.p95Ms, null);
    assert.equal(report.receiptToQuery.p95Ms, null);
    assert.equal(report.peerToDriver.samples, 2);
    assert.ok(!JSON.stringify(report).includes('private-id'));
});

test('Node timing subtracts socket acquisition, counts only the slow subset and joins the first query', () => {
    const report = timeline([
        base + ',peerNew,peerSocketUs,peerConnectUs,peerFinishUs,peerHeadersUs,firstQueryMs,firstQueryResponseMs,detailMs',
        'queued,a,202,1,1900,1901,1800,1000,1920,1921,1,10000,760000,780000,910000,1950,1970,1971',
        'queued,b,202,2,2010,2011,1800,2000,2020,2021,0,0,,1000,13000,2025,,'
    ].join('\n'), 2600);
    assert.equal(report.slow.requests, 1);
    assert.equal(report.slow.tcp.p95Ms, 750);
    assert.equal(report.slow.finishToGateway.p95Ms, 120);
    assert.equal(report.fresh.finishToAccept.p95Ms, 20);
    assert.equal(report.fresh.acceptToGateway.p95Ms, 100);
    assert.equal(report.reused.tcp.samples, 0);
    assert.equal(report.reused.socket.p95Ms, 0);
    assert.equal(report.connectionDisagreements, 0);
    assert.equal(report.receiptToQuery.p95Ms, 29);
    assert.equal(report.queryToBody.samples, 1);
    assert.equal(report.bodyToDetail.p95Ms, 1);
    assert.throws(() => timeline(base + '\nqueued,invalid', 1), /Invalid routing/);
});
