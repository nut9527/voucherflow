// P4 SQL admission only. Each scheduled POST has a row, including every NOT_SENT.
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { pathToFileURL } from 'node:url';

function stats(rows, value) {
    const numbers = rows.map(value).filter(Number.isFinite).sort((a, b) => a - b);
    if (!numbers.length) return null;
    const at = q => Math.round(numbers[Math.ceil(numbers.length * q) - 1] * 100) / 100;
    return { count: numbers.length, p50: at(.5), p95: at(.95), p99: at(.99), max: at(1) };
}

export function analyze(report, csv) {
    const { clientStartMs: origin, clientClock: host, databaseClock: vm } = report;
    if (!host?.valid || !vm || !Number.isFinite(origin)) throw Error('Missing clock calibration');
    const mid = c => (c.lowerClientOffsetMs + c.upperClientOffsetMs + 1) / 2;
    const [header, ...lines] = csv.trimEnd().split(/\r?\n/);
    const keys = header.split(',');
    const rows = lines.map(line => {
        const fields = line.split(',');
        if (fields.length !== keys.length) throw Error('Incomplete timing row');
        return Object.fromEntries(keys.map((k, i) => [k, k === 'flow' || k === 'outcome'
            ? fields[i] : fields[i] === '' ? null : Number(fields[i])]));
    });
    const sent = rows.filter(x => x.gatewayMs !== null);
    const missed = rows.filter(x => x.outcome === 'NOT_SENT');
    if (rows.length !== 22080 || sent.length !== report.timedClaims || sent.length !== report.gateway.measured
            || sent.length + missed.length !== rows.length || missed.some(x => x.sentUs !== null)
            || sent.some(x => keys.some(k => !['flow', 'outcome'].includes(k) && !Number.isFinite(x[k]))))
        throw Error('Missing measured POST or unaccounted request');
    const metrics = {
        schedule: x => (x.checkedUs - x.plannedUs) / 1000,
        toPeer: x => x.peerMs + mid(host) - origin - x.sentUs / 1000,
        socket: x => x.socketUs / 1000,
        socketToWrite: x => (x.finishUs - x.socketUs) / 1000,
        writeToGateway: x => vm.valid ? x.gatewayMs + mid(vm) - x.peerMs - mid(host) - x.finishUs / 1000 : null,
        gatewayToApp: x => x.appMs - x.gatewayMs,
        beforeAdmission: x => x.beforeAdmissionUs / 1000,
        permit: x => x.permitUs < 0 ? null : x.permitUs / 1000,
        session: x => x.sessionUs < 0 ? null : x.sessionUs / 1000,
        admission: x => x.admissionUs / 1000,
        afterAdmission: x => x.afterAdmissionUs / 1000,
        borrow: x => x.borrowUs < 0 ? null : x.borrowUs / 1000,
        commit: x => x.commitUs < 0 ? null : x.commitUs / 1000,
        returnToDriver: x => vm.valid ? origin + x.receivedUs / 1000 - x.appMs - mid(vm)
            - (x.beforeAdmissionUs + x.admissionUs + x.afterAdmissionUs) / 1000 : null,
        driverFinish: x => (x.releasedUs - x.receivedUs) / 1000,
        claimHeld: x => (x.releasedUs - x.checkedUs) / 1000,
        complete: x => (x.receivedUs - x.plannedUs) / 1000
    };
    const summarize = xs => Object.fromEntries(Object.entries(metrics).map(([name, fn]) => [name, stats(xs, fn)]));
    // Keep the demand cohort and completed receipt rate separate. All endpoints use the driver clock.
    const accepted = sent.filter(x => x.outcome === '202_OK');
    const peakAccepted = accepted.filter(x => x.plannedUs >= 12e6 && x.plannedUs < 28e6);
    const inWindow = peakAccepted.filter(x => x.receivedUs >= 12e6 && x.receivedUs < 28e6);
    const throughput = {
        accepted: accepted.length, peakAccepted: peakAccepted.length, peakReceipts: inWindow.length,
        peakReceiptsPerSecond: inWindow.length / 16, latePeakReceipts: peakAccepted.length - inWindow.length
    };
    const seconds = [];
    for (let second = 12; second < 36; second++) {
        const due = x => Math.floor(x.plannedUs / 1e6) === second;
        const actual = sent.filter(due);
        const drops = missed.filter(due);
        const arrivals = vm.valid ? sent.filter(x => Math.floor((x.gatewayMs + mid(vm) - origin) / 1000) === second).length : null;
        seconds.push({ second, measured: actual.length, missed: drops.length, arrivals,
            acceptedByPlan: accepted.filter(due).length,
            receipts: accepted.filter(x => Math.floor(x.receivedUs / 1e6) === second).length,
            ...Object.fromEntries(Object.entries(summarize(actual)).map(([k, v]) => [k, v?.p95 ?? null])) });
    }
    const peak = sent.filter(x => x.plannedUs < 28e6);
    const coverage = {};
    for (const flow of ['hotA', 'hotB', 'small']) {
        const planned = rows.filter(x => x.flow === flow && x.plannedUs < 28e6).length;
        const xs = peak.filter(x => x.flow === flow);
        const early = x => x.gatewayMs + vm.upperClientOffsetMs + 1 < origin + 28000;
        const onTime = vm.valid ? xs.filter(x => early(x) && x.gatewayMs + vm.lowerClientOffsetMs >= origin + 12001).length : null;
        coverage[flow] = { planned, measured: xs.length, gatewayInPeakLowerBound: onTime };
    }
    const first = missed[0]?.checkedUs;
    const blocked = first == null ? [] : sent.filter(x => x.checkedUs <= first && x.releasedUs > first);
    // The cross-machine estimates use interval midpoints. Keep the uncertainty explicit, even for negative values.
    const uncertainty = c => (c.upperClientOffsetMs - c.lowerClientOffsetMs + 1) / 2;
    return { coverage, throughput, seconds, peak: summarize(peak), firstMissMs: first == null ? null : first / 1000,
        writeToGatewayUncertaintyMs: vm.valid ? uncertainty(host) + uncertainty(vm) : null,
        inFlightAtFirstMiss: blocked.length,
        waitingSocketEstimate: blocked.filter(x => x.peerMs + mid(host) - origin + x.socketUs / 1000 > first / 1000
            && x.peerMs + mid(host) - origin <= first / 1000).length,
        opening: summarize(peak.filter(x => x.plannedUs < 17e6)),
        fresh: summarize(peak.filter(x => x.connectUs >= 0)),
        reused: summarize(peak.filter(x => x.connectUs < 0)),
        accepted: summarize(peakAccepted),
        limited: summarize(peak.filter(x => x.outcome === '429_RATE_LIMITED')) };
}

export function readTimeline(path) {
    return analyze(JSON.parse(readFileSync(path, 'utf8').replace(/^\uFEFF/, '')),
        readFileSync(join(dirname(path), 'capacity-ingress.csv'), 'utf8'));
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
    console.log(JSON.stringify(readTimeline(process.argv[2]), null, 2));
}
