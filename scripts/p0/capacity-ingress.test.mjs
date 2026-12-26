import test from 'node:test';
import assert from 'node:assert/strict';
import { analyze } from './capacity-ingress.mjs';

const clock = { valid: true, lowerClientOffsetMs: -1, upperClientOffsetMs: 0 };
const report = { clientStartMs: 0, clientClock: clock, databaseClock: clock,
    timedClaims: 22079, gateway: { measured: 22079 } };

test('retains misses, separates planned seconds from arrivals and excludes delayed posts from coverage', () => {
    const header = 'flow,plannedUs,checkedUs,sentUs,receivedUs,releasedUs,outcome,peerMs,endMs,socketUs,'
        + 'connectUs,finishUs,headersUs,gatewayMs,appMs,sessionUs,permitUs,borrowUs,commitUs,'
        + 'beforeAdmissionUs,admissionUs,afterAdmissionUs';
    const miss = 'hotA,12005000,12005001,,,,NOT_SENT' + ','.repeat(15);
    const early = 'hotA,12000000,12000001,12000001,12100000,12100050,202_OK,12001,12099,10000,'
        + '-1,11000,97000,12013,12014,10,5,1,2,5000,2000,78000';
    const late = early.replace('12013,12014', '28000,28001').replace('12100000,12100050', '28000000,28000050');
    const data = [header, miss, late, ...Array(22078).fill(early)].join('\n');
    const result = analyze(report, data);
    assert.equal(result.seconds[0].missed, 1);
    assert.equal(result.seconds[0].socket, 10);
    assert.equal(result.seconds[0].arrivals, 22078);
    assert.equal(result.seconds[0].acceptedByPlan, 22079);
    assert.equal(result.seconds[0].receipts, 22078);
    assert.equal(result.seconds[16].receipts, 1);
    assert.deepEqual(result.throughput, {
        accepted: 22079, peakAccepted: 22079, peakReceipts: 22078,
        peakReceiptsPerSecond: 22078 / 16, latePeakReceipts: 1
    });
    assert.equal(result.coverage.hotA.gatewayInPeakLowerBound, 22078);
    assert.equal(result.inFlightAtFirstMiss, 22079);
    assert.equal(result.waitingSocketEstimate, 22079);
    assert.equal(result.opening.admission.p95, 2);
    const uncalibrated = analyze({ ...report, databaseClock: { valid: false } }, data);
    assert.equal(uncalibrated.opening.socket.p95, 10);
    assert.equal(uncalibrated.opening.writeToGateway, null);
    assert.equal(uncalibrated.coverage.hotA.gatewayInPeakLowerBound, null);
    assert.throws(() => analyze(report, header + '\n' + early), /Missing measured POST/);
    assert.throws(() => analyze({ ...report, databaseClock: null }, data), /clock/);
});
