import { createReadStream } from 'node:fs';
import { readFile, realpath, writeFile } from 'node:fs/promises';
import { isAbsolute, join, relative } from 'node:path';
import { createInterface } from 'node:readline';
import { pathToFileURL } from 'node:url';

const header = 'flow,id,plannedUs,dispatchUs,sentUs,peerSentMs,socketUs,connectUs,finishUs,headersUs,peerReceivedMs,completedUs,sequence,acceptMs,receiveMs,writeMs,status,valid,bytes,error';
const statuses = { claim: 202, result: 200, direct: 201, read: 200, redeem: 200, supplier: 202 };
const storeRates = { direct: 30, read: 20, redeem: 10, supplier: 2 };
const number = value => value === '' ? NaN : Number(value);
const round = x => Math.round(x * 1000) / 1000;

// Nearest rank. Keep negative cross-clock measurements visible, including within clock uncertainty.
function distribution(values) {
    const sorted = Float64Array.from(values).sort();
    values.length = 0;
    const at = p => sorted.length ? round(sorted[Math.ceil(sorted.length * p) - 1]) : null;
    return { samples: sorted.length, p50Ms: at(.50), p95Ms: at(.95), p99Ms: at(.99), maxMs: at(1) };
}

const timingKeys = ['dispatch', 'dispatchToSend', 'sendToPeer', 'socket', 'tcp', 'requestFinish',
    'headers', 'toServer', 'serverWait', 'responseTransfer', 'http', 'peerToMain', 'endToEnd'];

function connection() {
    return { count: 0, over500: 0, toServer: [], socket: [], tcp: [], toAccept: [], acceptToReceive: [] };
}

function flow(planned, seconds) {
    return {
        planned, rows: 0, duplicates: 0, sent: 0, inWindow: 0, early: 0, late: 0, notSent: 0,
        transportFailed: 0, invalid: 0, valid: 0, bytes: 0, nearBoundary: 0,
        bySecond: Array(seconds).fill(0),
        timings: Object.fromEntries(timingKeys.map(key => [key, []])),
        connections: { new: connection(), reused: connection(), unknown: connection() }
    };
}

function add(series, value) {
    if (Number.isFinite(value)) series.push(value);
}

function checkRate(data, target) {
    data.outsideTolerance = [];
    data.bySecond.forEach((value, second) => {
        if (Math.abs(value - target) * 20 > target) data.outsideTolerance.push(second);
    });
}

export async function summarize(run, lines) {
    const { rate, seconds, startMs, peerOffsetMs, serverOffsetMs, clockErrorMs } = run;
    if (![rate, seconds].every(n => Number.isSafeInteger(n) && n > 0) ||
        ![startMs, peerOffsetMs, serverOffsetMs, clockErrorMs].every(Number.isFinite) || clockErrorMs < 0)
        throw new Error('Invalid calibration rate, duration or clock data');
    const rates = { claim: rate, result: rate, ...storeRates };
    const flows = Object.create(null), ids = Object.create(null);
    const arrivals = {};
    for (const name of ['claim', 'result', 'store']) {
        arrivals[name] = { bySecond: Array(seconds).fill(0), early: 0, late: 0, missing: 0 };
    }
    for (const [kind, perSecond] of Object.entries(rates)) {
        flows[kind] = flow(perSecond * seconds, seconds);
        ids[kind] = new Map();
    }
    const reasons = [];
    let lineNumber = 0;
    for await (const line of lines) {
        lineNumber++;
        if (lineNumber === 1) {
            if (line.replace(/^\uFEFF/, '') !== header) throw new Error('Unexpected timeline.csv schema');
            continue;
        }
        if (!line) continue;
        // The driver writes unquoted numeric fields and a short error code, never a response body.
        const cells = line.split(',');
        const kind = cells[0], id = Number(cells[1]), f = flows[kind];
        if (cells.length !== 20 || !f || !Number.isSafeInteger(id) || id <= 0)
            throw new Error('Invalid timeline row ' + lineNumber);
        const [, , planned, dispatchUs, sentUs, peerSent, socket, connect, finish, headers, peerReceived,
            completedUs, seq, accepted, received, written, status, valid, bytes] = cells.map(number);
        const inbound = arrivals[Object.hasOwn(storeRates, kind) ? 'store' : kind];
        const receiveAt = received - serverOffsetMs - startMs;
        if (!Number.isFinite(receiveAt)) inbound.missing++;
        else if (receiveAt < 0) inbound.early++;
        else if (receiveAt >= seconds * 1000) inbound.late++;
        else inbound.bySecond[Math.floor(receiveAt / 1000)]++;
        // On query permit timeout the JVM leaves the three not-yet-recorded markers at zero.
        const absent = !Number.isFinite(peerSent) && !status;
        const dispatch = absent && !dispatchUs ? NaN : dispatchUs;
        const sent = absent && !sentUs ? NaN : sentUs;
        const completed = absent && !completedUs ? NaN : completedUs;
        f.rows++;
        if (ids[kind].has(id)) f.duplicates++;
        else ids[kind].set(id, kind === 'claim' ? planned : completed);
        const at = peerSent - peerOffsetMs - startMs;
        const sentByPeer = Number.isFinite(at);
        if (sentByPeer) {
            f.sent++;
            if (at < 0) f.early++;
            else if (at >= seconds * 1000) f.late++;
            else {
                f.inWindow++;
                f.bySecond[Math.floor(at / 1000)]++;
            }
            if (Math.abs(at - Math.round(at / 1000) * 1000) <= clockErrorMs) f.nearBoundary++;
        }
        if (!status) {
            if (sentByPeer) f.transportFailed++;
        } else if (status !== statuses[kind] || valid !== 1 || cells[19]) f.invalid++;
        else f.valid++;
        if (Number.isFinite(bytes)) f.bytes += bytes;

        const t = f.timings;
        const travel = received - serverOffsetMs - (peerSent - peerOffsetMs);
        add(t.dispatch, (dispatch - planned) / 1000);
        add(t.dispatchToSend, (sent - dispatch) / 1000);
        add(t.sendToPeer, at - sent / 1000);
        add(t.socket, socket / 1000);
        add(t.tcp, (connect - socket) / 1000);
        add(t.requestFinish, finish / 1000);
        add(t.headers, headers / 1000);
        add(t.toServer, travel);
        add(t.serverWait, written - received);
        add(t.responseTransfer, peerReceived - peerOffsetMs - (written - serverOffsetMs));
        add(t.http, peerReceived - peerSent);
        add(t.peerToMain, completed / 1000 - (peerReceived - peerOffsetMs - startMs));
        add(t.endToEnd, (completed - planned) / 1000);
        if (!sentByPeer) continue;
        const conn = seq === 1 ? f.connections.new : seq > 1 ? f.connections.reused : f.connections.unknown;
        conn.count++;
        if (travel > 500) conn.over500++;
        add(conn.toServer, travel);
        add(conn.socket, socket / 1000);
        add(conn.tcp, (connect - socket) / 1000);
        if (seq === 1) {
            add(conn.toAccept, accepted - serverOffsetMs - (peerSent - peerOffsetMs));
            add(conn.acceptToReceive, received - accepted);
        }
    }
    if (lineNumber === 0) throw new Error('Empty timeline.csv');

    const pairing = { matched: 0, missingResults: 0, orphanResults: 0 };
    const claimToResult = [];
    for (const [id, planned] of ids.claim) {
        if (!ids.result.has(id)) pairing.missingResults++;
        else {
            pairing.matched++;
            add(claimToResult, (ids.result.get(id) - planned) / 1000);
        }
    }
    pairing.orphanResults = ids.result.size - pairing.matched;
    if (pairing.matched !== rate * seconds || pairing.missingResults || pairing.orphanResults)
        reasons.push('claim/result ID pairing mismatch');
    flows.result.timings.claimToResult = claimToResult;
    const server = { requests: run.after.requests - run.before.requests, counts: {},
        connections: run.after.connections - run.before.connections,
        cpuMs: ((run.after.cpu.userUs - run.before.cpu.userUs) + (run.after.cpu.systemUs - run.before.cpu.systemUs)) / 1000 };
    const store = { bySecond: Array(seconds).fill(0) };
    const totals = ['planned', 'rows', 'sent', 'inWindow', 'early', 'late', 'notSent',
        'transportFailed', 'invalid', 'valid'];
    for (const [kind, f] of Object.entries(flows)) {
        const observed = run.after.counts[kind] - run.before.counts[kind];
        server.counts[kind] = observed;
        f.notSent = Math.max(0, f.planned - f.sent);
        if (f.rows !== f.planned || f.duplicates || [...ids[kind].keys()].some(id => id > f.planned))
            reasons.push(kind + ': invalid ID range, incomplete or duplicate timeline');
        if (f.sent !== f.planned) reasons.push(kind + ': send count mismatch');
        if (f.valid !== f.planned) reasons.push(kind + ': incomplete valid responses');
        if (observed !== f.planned) reasons.push(kind + ': fixture receive count mismatch');
        // Results follow receipt completion, including the tail after the submission window.
        if (kind !== 'result' && (f.early || f.late)) reasons.push(kind + ': sent outside window');
        if (Object.hasOwn(storeRates, kind)) {
            for (const key of totals) store[key] = (store[key] ?? 0) + f[key];
            f.bySecond.forEach((n, i) => store.bySecond[i] += n);
        }
        for (const [key, values] of Object.entries(f.timings)) f.timings[key] = distribution(values);
        for (const conn of Object.values(f.connections)) {
            for (const [key, values] of Object.entries(conn)) {
                if (Array.isArray(values)) conn[key] = distribution(values);
            }
        }
    }
    if (server.requests !== (rate * 2 + 62) * seconds) reasons.push('fixture total mismatch');
    checkRate(flows.claim, rate);
    checkRate(flows.result, rate);
    checkRate(store, 62);
    server.arrivals = arrivals;
    for (const [name, data] of Object.entries(arrivals)) checkRate(data, name === 'store' ? 62 : rate);
    if (flows.claim.outsideTolerance.length) reasons.push('claim: per-second deviation exceeds 5%');
    if (flows.result.outsideTolerance.length) reasons.push('result: per-second deviation exceeds 5%');
    if (store.outsideTolerance.length) reasons.push('store: per-second deviation exceeds 5%');
    const clock = { clockErrorMs, endErrorMs: run.endClockErrorMs ?? null,
        peerDriftMs: Number.isFinite(run.endPeerOffsetMs) ? run.endPeerOffsetMs - peerOffsetMs : null,
        serverDriftMs: Number.isFinite(run.endServerOffsetMs) ? run.endServerOffsetMs - serverOffsetMs : null };
    return { passed: !reasons.length, reasons, run, flows, store, pairing, server, clock };
}

async function main(directory) {
    if (!directory || isAbsolute(directory) || relative(process.cwd(), await realpath(directory)).startsWith('..'))
        throw new Error('Expected a project-relative calibration run directory');
    const run = JSON.parse((await readFile(join(directory, 'run.json'), 'utf8')).replace(/^\uFEFF/, ''));
    const lines = createInterface({ input: createReadStream(join(directory, 'timeline.csv')), crlfDelay: Infinity });
    const report = await summarize(run, lines);
    if (process.argv[3] === '--json') {
        console.log(JSON.stringify(report));
        return;
    }
    await writeFile(join(directory, 'summary.json'), JSON.stringify(report, null, 2) + '\n');
    const { claim, result } = report.flows;
    console.log('VF_P0_REPORT passed=%s claims=%d/%d results=%d/%d store=%d/%d rateMiss=%d/%d/%d lateResults=%d toServerP95Ms=%s',
        report.passed, claim.valid, claim.planned, result.valid, result.planned, report.store.valid,
        report.store.planned, claim.outsideTolerance.length, result.outsideTolerance.length, report.store.outsideTolerance.length,
        result.late, claim.timings.toServer.p95Ms);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) await main(process.argv[2]);
