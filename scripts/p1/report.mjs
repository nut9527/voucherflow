import { createHash } from 'node:crypto';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

const hash = value => createHash('sha256').update(value).digest('hex');
const round = n => Math.round(n * 1000) / 1000;
function stats(values) {
    const a = values.filter(Number.isFinite).sort((x,y) => x-y);
    const at = p => a.length ? round(a[Math.ceil(a.length * p) - 1]) : null;
    return { n: a.length, p50: at(.50), p95: at(.95), p99: at(.99), max: at(1),
        over10: a.filter(x => x > 10).length, over500: a.filter(x => x > 500).length };
}

export function summarize(run, text, gateway, path, resources = []) {
    const [line, ...lines] = text.trim().split(/\r?\n/);
    const fields = line.split(',');
    const rows = lines.map(line => {
        const cells = line.split(',');
        if (cells.length !== fields.length) throw Error('Incomplete timeline row');
        return Object.fromEntries(fields.map((k,i) => [k, ['flow','trace'].includes(k) ? cells[i] :
            cells[i] === '' ? NaN : Number(cells[i])]));
    });
    const { seconds, hotSeconds, leadSeconds, fresh, startMs, peerMs, backendMs } = run;
    const expected = { claim: 600 * hotSeconds, result: 600 * hotSeconds, direct: 30 * seconds,
        read: 20 * seconds, redeem: 10 * seconds, supplier: 2 * seconds };
    const checks = [], missed = [];
    const check = (ok, message) => { if (!ok) checks.push(message); };
    const groups = Object.groupBy(rows, x => x.flow);
    const claim = groups.claim ?? [], result = groups.result ?? [];
    const store = rows.filter(x => x.flow !== 'claim' && x.flow !== 'result');
    const freshRows = claim.filter(x => x.sequence === 1), reused = claim.filter(x => x.sequence > 1);
    const offset = backendMs - peerMs;
    const toGateway = x => x.gatewayMs - x.peerMs - offset;
    const endToEnd = x => (x.doneUs - x.plannedUs) / 1000;
    const time = (group, fn) => stats(group.map(fn));
    check(new Set(rows.map(x => x.trace)).size === rows.length, 'duplicate trace');
    check(rows.length === Object.values(expected).reduce((a,b) => a+b, 0), 'row count');
    check(rows.every(x => x.valid === 1 && x.trace && x.sequence >= 1 &&
        [x.gatewayMs,x.forwardMs,x.backendMs,x.writeMs,x.receivedMs,x.peerMs,x.doneUs,x.finishUs,x.socketUs,x.headersUs]
            .every(Number.isFinite)), 'missing observation');
    check(rows.every(x => x.forwardMs >= x.gatewayMs && x.backendMs >= x.forwardMs && x.writeMs >= x.backendMs),
        'inconsistent server clocks');
    check(run.after.errors === 0 && run.after.repeated === 0, 'backend errors or repeats');
    check(run.after.lookup === (gateway === 'node' ? 3 : 0), 'unexpected campaign lookup count');
    for (const [kind,count] of Object.entries(expected)) {
        const items = groups[kind] ?? [];
        const role = kind === 'claim' ? 8081 : kind === 'result' ? (gateway === 'nginx' ? 8082 : 8081) : 8080;
        check(items.length === count && new Set(items.map(x => x.id)).size === count &&
            items.every(x => Number.isInteger(x.id) && x.id >= 1 && x.id <= count && x.role === role),
        kind + ' ID range, port or count');
        check(run.after[kind] - run.before[kind] === count, kind + ' backend count');
    }
    const claims = new Map(claim.map(x => [x.id,x]));
    check(result.every(x => x.plannedUs === claims.get(x.id)?.doneUs), 'claim/result pairing');
    check(claim.every(x => {
        const planned = fresh === 30 && (x.id - 1) % 20 === 9;
        return (x.sequence === 1) === planned && x.newSocket === Number(planned) &&
            Number.isFinite(x.connectUs) === planned && Number.isFinite(x.acceptMs);
    }), 'planned, client and gateway socket mismatch');
    function buckets(items, start, width, getMs) {
        const out = Array(width).fill(0);
        for (const row of items) {
            const i = Math.floor(getMs(row) / 1000) - start;
            if (i >= 0 && i < width) out[i]++;
        }
        return out;
    }
    const dispatch = x => x.dispatchUs / 1000;
    const peer = x => x.peerMs - peerMs - startMs;
    const bySecond = {
        dispatch: buckets(claim, leadSeconds, hotSeconds, dispatch),
        peer: buckets(claim, leadSeconds, hotSeconds, peer),
        fresh: buckets(freshRows, leadSeconds, hotSeconds, peer),
        store: buckets(store, 0, seconds, dispatch)
    };
    check(bySecond.fresh.every(n => n === fresh), 'per-second new connection schedule');
    if (bySecond.dispatch.some(n => Math.abs(n - 600) > 30) ||
            bySecond.dispatch.reduce((a,b) => a+b, 0) !== expected.claim ||
            bySecond.peer.some(n => Math.abs(n - 600) > 30)) missed.push('claim arrival rate');
    const hotStart = leadSeconds * 1000, hotEnd = hotStart + hotSeconds * 1000;
    const mixed = rows.filter(x => x.plannedUs / 1000 >= hotStart && x.plannedUs / 1000 < hotEnd);
    const segments = items => ({
        count: items.length, clientToGateway: time(items, toGateway),
        prepare: time(items, x => x.forwardMs - x.gatewayMs),
        toBackend: time(items, x => x.backendMs - x.gatewayMs),
        afterPrepare: time(items, x => x.backendMs - x.forwardMs),
        backendHold: time(items, x => x.writeMs - x.backendMs),
        tcp: time(items, x => (x.connectUs - x.socketUs) / 1000),
        finishToAccept: time(items.filter(x => x.sequence === 1), x => x.acceptMs - x.peerMs - offset - x.finishUs / 1000),
        acceptToHeaders: time(items.filter(x => x.sequence === 1), x => x.gatewayMs - x.acceptMs),
        total: time(items, endToEnd)
    });
    const flows = { claim: segments(claim), fresh: segments(freshRows), reused: segments(reused),
        result: segments(result), store: segments(store), mixed: segments(mixed) };
    for (const kind of ['claim','result','store','mixed']) {
        if (flows[kind].toBackend.p95 > 10) missed.push(kind + ' gateway to backend P95 > 10 ms');
    }
    const queryWait = time(result, x => (x.dispatchUs - x.plannedUs) / 1000);
    const toDetail = time(result, x => (x.doneUs - claims.get(x.id)?.plannedUs) / 1000);
    const sampled = resources.filter(x => x.at >= startMs + hotStart && x.at < startMs + hotEnd);
    const host = run.resources.filter(x => x.ms >= hotStart && x.ms < hotEnd);
    const cpu = name => {
        const a = resources.filter(x => x.at <= startMs + hotStart).at(-1);
        const b = resources.find(x => x.at >= startMs + hotEnd);
        return a && b ? round((b[name] - a[name]) / (b.at - a.at) / 1000) : null;
    };
    return { gateway, path, fresh, seconds, valid: !checks.length, passed: !checks.length && !missed.length,
        checks, missed, expected, bySecond, flows, queryWait, toDetail, lookup: run.after.lookup,
        clock: { peerMs, backendMs, errorMs: run.errorMs, endErrorMs: run.endErrorMs,
            peerDrift: run.endPeerMs - peerMs, backendDrift: run.endBackendMs - backendMs },
        resources: { hostCpu: time(host, x => x.cpu), gatewayCores: cpu('gatewayCpuUs'),
            backendCores: cpu('backendCpuUs'), listenQueue: time(sampled, x => x.listenQueue),
            dropped: time(sampled, x => x.ListenDrops), overflows: time(sampled, x => x.ListenOverflows) } };
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
    const [, , dir, gateway, path] = process.argv;
    const raw = await readFile(join(dir, 'timeline.csv'), 'utf8');
    const meta = await readFile(join(dir, 'run.json'), 'utf8');
    const run = JSON.parse(meta);
    const samples = run.seconds === 60 ? await readFile(join(dir, 'resources.json'), 'utf8') : '[]';
    const report = summarize(run, raw, gateway, path, JSON.parse(samples));
    report.hashes = { timeline: hash(raw), run: hash(meta), resources: hash(samples) };
    await writeFile(join(dir, 'summary.json'), JSON.stringify(report, null, 2) + '\n', { flag: 'wx' });
    const { claim, fresh } = report.flows;
    console.log('P1 valid=%s passed=%s new=%d slow=%d upperP95=%s totalP95=%s %s',
        report.valid, report.passed, fresh.count, claim.clientToGateway.over500, claim.toBackend.p95,
        claim.total.p95, [...report.checks, ...report.missed].join(', '));
}
