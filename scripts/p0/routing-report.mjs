// Read-only diagnostics. Reject unexpected files and export only aggregate measurements.
import { createHash } from 'node:crypto';
import { readFile, realpath } from 'node:fs/promises';
import { basename, dirname, join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const sha256 = data => createHash('sha256').update(data).digest('hex');
const pick = (object, keys) => Object.fromEntries(keys.split(' ').map(k => [k, object?.[k] ?? null]));
const finite = Number.isFinite;
const round = n => Math.round(n * 1000) / 1000;
function stats(values) {
    const sorted = values.filter(finite).sort((a, b) => a - b);
    const at = p => sorted.length ? round(sorted[Math.ceil(sorted.length * p) - 1]) : null;
    return { samples: sorted.length, p95Ms: at(.95), maxMs: at(1), over500: sorted.filter(n => n > 500).length };
}

// Events measured on the peer use monotonic microseconds from its HTTP dispatch.
// Socket sequence numbers come from the gateway, so both Java and Node can be compared.
function connections(rows) {
    return {
        requests: rows.length,
        peerToGateway: stats(rows.map(r => r.gatewayMs - r.peerSentMs)),
        socket: stats(rows.map(r => r.peerSocketUs / 1000)),
        tcp: stats(rows.map(r => (r.peerConnectUs - r.peerSocketUs) / 1000)),
        connectToFinish: stats(rows.map(r => (r.peerFinishUs - r.peerConnectUs) / 1000)),
        finish: stats(rows.map(r => r.peerFinishUs / 1000)),
        headers: stats(rows.map(r => r.peerHeadersUs / 1000)),
        finishToGateway: stats(rows.map(r => r.gatewayMs - r.peerSentMs - r.peerFinishUs / 1000)),
        gatewayToApp: stats(rows.map(r => r.appMs - r.gatewayMs))
    };
}

function checkPlan(claims, plan, seconds) {
    if (!plan) return null;
    if (![10, 60].includes(seconds)) throw Error('Unsupported claim window');
    const seen = new Set();
    const freshBySecond = Array(seconds).fill(0);
    let mismatches = 0;
    for (const row of claims) {
        const i = row.claimIndex;
        if (!Number.isInteger(i) || i < 0 || i >= seconds * 600 || seen.has(i)) { mismatches++; continue; }
        seen.add(i);
        const expected = Number(plan.freshPerSecond === 30 && i % 20 === 9);
        if (row.socketRequest === 1) freshBySecond[Math.floor(i / 600)]++;
        if (row.plannedNew !== expected || row.peerNew !== expected ||
                (expected ? row.socketRequest !== 1 : !(row.socketRequest > 1)) ||
                !finite(row.peerSentMs) || !finite(row.peerSocketUs) || !finite(row.gatewayMs) ||
                finite(row.peerConnectUs) !== Boolean(expected)) mismatches++;
    }
    const verified = seen.size === seconds * 600 && mismatches === 0 && plan.nodeVersion === '22.14.0' &&
        plan.warmSockets === 256 && [0, 30].includes(plan.freshPerSecond) &&
        freshBySecond.every(count => count === plan.freshPerSecond);
    return { ...plan, verified, freshBySecond, mismatches, unique: seen.size };
}

// CSV timestamps are rounded to milliseconds. Use the driver's monotonic resultReads for acceptance.
function querySeconds(claims, startMs) {
    if (!finite(startMs)) return null;
    const groups = new Map();
    for (const row of claims) {
        if (!finite(row.plannedMs)) continue;
        const second = Math.floor((row.plannedMs - startMs) / 1000);
        if (!groups.has(second)) groups.set(second, { all: [], committed: [] });
        const group = groups.get(second);
        const elapsed = row.detailMs - row.firstQueryMs;
        group.all.push(elapsed);
        if (row.firstQueryMs > row.issueCommitUpperMs) group.committed.push(elapsed);
    }
    return Object.fromEntries([...groups].map(([second, group]) => [second, {
        firstGetToDetail: stats(group.all), alreadyCommitted: stats(group.committed)
    }]));
}

export function timeline(csv, endMs, plan, startMs, seconds = 10) {
    const [header, ...lines] = csv.trim().split(/\r?\n/);
    const fields = header.split(',');
    for (const field of ['flow', 'gatewayMs', 'appMs', 'peerSentMs', 'peerReceivedMs', 'socketRequest', 'status']) {
        if (!fields.includes(field)) throw Error('Incomplete routing timeline schema');
    }
    const claims = [];
    for (const line of lines) {
        const cells = line.split(',');
        if (cells.length !== fields.length) throw Error('Invalid routing timeline row');
        if (cells[fields.indexOf('flow')] !== 'queued') continue;
        const row = {};
        for (const [i, key] of fields.entries()) {
            if (!/Ms$|^peer\w+Us$|^(?:status|socketRequest|peerNew|claimIndex|plannedNew)$/.test(key)) continue;
            // Older reports used zero for absent epochs. Zero microseconds is a valid event.
            const n = cells[i] === '' ? NaN : Number(cells[i]);
            row[key] = key.endsWith('Ms') && n <= 0 ? NaN : n;
        }
        claims.push(row);
    }
    const fresh = claims.filter(r => r.socketRequest === 1);
    const reused = claims.filter(r => r.socketRequest > 1);
    const unknown = claims.filter(r => !(r.socketRequest >= 1));
    const slow = claims.filter(r => r.gatewayMs - r.peerSentMs > 500);
    const elapsed = (a, b) => stats(claims.map(r => r[b] - r[a]));
    return {
        plan: checkPlan(claims, plan, seconds),
        status202: claims.filter(r => r.status === 202).length,
        status503: claims.filter(r => r.status === 503).length,
        missingHttp: claims.filter(r => !(r.status > 0)).length,
        missingGateway: claims.filter(r => !finite(r.gatewayMs)).length,
        missingApp: claims.filter(r => !finite(r.appMs)).length,
        gatewayAfterWindow: finite(endMs) ? claims.filter(r => r.gatewayMs >= endMs).length : null,
        planToDispatch: elapsed('plannedMs', 'sentMs'), dispatchToPeer: elapsed('sentMs', 'peerSentMs'),
        peerToDriver: elapsed('peerReceivedMs', 'responseMs'),
        receiptToQuery: elapsed('responseMs', 'firstQueryMs'),
        receiptToQueue: elapsed('responseMs', 'queryQueuedMs'),
        queueToPermit: elapsed('queryQueuedMs', 'firstQueryMs'),
        queryToBody: elapsed('firstQueryMs', 'firstQueryResponseMs'),
        bodyToDetail: elapsed('firstQueryResponseMs', 'detailMs'),
        queryByPlannedSecond: querySeconds(claims, startMs),
        all: connections(claims), fresh: {
            ...connections(fresh),
            peerToAccept: stats(fresh.map(r => r.acceptedSocketMs - r.peerSentMs)),
            finishToAccept: stats(fresh.map(r => r.acceptedSocketMs - r.peerSentMs - r.peerFinishUs / 1000)),
            acceptToGateway: stats(fresh.map(r => r.gatewayMs - r.acceptedSocketMs))
        },
        reused: connections(reused), unknown: connections(unknown), slow: connections(slow),
        connectionDisagreements: claims.filter(r => finite(r.peerNew) && r.socketRequest >= 1 &&
            (r.peerNew === 1) !== (r.socketRequest === 1)).length
    };
}

// Use two actual samples bracketing the burst, without counting warm-up or post-run probes.
export function resultTraffic(samples, seconds = 10) {
    const before = samples?.filter(x => x.relativeMs < 0).at(-1);
    const after = samples?.find(x => x.relativeMs >= (seconds + 2) * 1000);
    if (!before || !after) return null;
    const a = before.metrics, b = after.metrics;
    const sum = (point, name) => point.redisCommands.byType[name]?.started ?? 0;
    return { fromMs: before.relativeMs, throughMs: after.relativeMs,
        cpuMs: b.processCpuMs - a.processCpuMs, jitMs: b.jitMs - a.jitMs,
        redis: Object.fromEntries(['HGETALL','EXISTS','EVALSHA','GET'].map(k => [k, sum(b,k) - sum(a,k)])) };
}

async function readRun(input) {
    const root = fileURLToPath(new URL('../../.local/perf', import.meta.url));
    const path = await realpath(input);
    const run = basename(path) === 'adaptive-3x250' ? dirname(path) : path;
    if (dirname(run) !== root || !/^queued-capacity-\d{8}T\d{9}Z$/.test(basename(run)))
        throw Error('Expected a project queued-capacity run directory');
    async function load(name) {
        const file = join(run, 'adaptive-3x250', name);
        if (await realpath(file) !== file) throw Error('Unexpected routing evidence link');
        return readFile(file);
    }
    const [raw, csv] = await Promise.all([load('result.json'), load('routing-timeline.csv')]);
    const log = await load('queued-gateway.log').catch(error => {
        if (error.code === 'ENOENT') return null;
        throw error;
    });
    const loopMaxima = [];
    for (const line of log?.toString().split(/\r?\n/) ?? []) {
        if (line.startsWith('VF_GATEWAY_IO ')) loopMaxima.push(JSON.parse(line.slice(14)).loopMaxMs);
    }
    const parsed = JSON.parse(raw.toString().replace(/^\uFEFF/, ''));
    const r = Array.isArray(parsed) && parsed.length === 1 ? parsed[0] : parsed;
    if (r.routing?.entry !== 'gateway' || r.routing.timeline !== 'routing-timeline.csv')
        throw Error('Expected a gateway routing run');
    const e = r.environment, d = e.deployment, hot = r.hotDelivery;
    const claim = timeline(csv.toString(), r.hotWindowEndMs, r.connectionPlan, r.hotWindowStartMs, r.hotWindowDurationSeconds);
    const store = Object.fromEntries(['direct', 'read', 'redeem', 'supplier'].map(k =>
        [k, pick(r.flows[k], 'planned sent valid successfulP95Ms')]));
    for (const key of ['direct', 'supplier']) {
        const rejected = r.storeClaimRejections?.[key];
        store[key].http429 = rejected?.client429 ?? null;
        store[key].concurrencyRejected = rejected?.byReason?.concurrency ?? null;
        store[key].rejectionCountsMatch = rejected?.countsMatch ?? null;
    }
    return {
        run: basename(run), resultSha256: sha256(raw), timelineSha256: sha256(csv),
        gatewayLogSha256: log ? sha256(log) : null, gatewayLoopIntervals: stats(loopMaxima),
        fingerprints: { jar: r.workerJarSha256, ...pick(d,
            'imageId supplierImageId supplierDbImageId gatewayImageId gatewayScriptSha256 gatewayClientScriptSha256 gatewayClientProbeSha256 resultImageId resultOverlaySha256 lookupSha256') },
        settings: { ...pick(e, 'gatewayEngine gatewayClient gatewayPath gatewayWorkers routingClaimConnections maxParallelHotResultRequests'),
            ...pick(e, 'resultApiLayout hotApiGeneralConnections resultApiGeneralConnections apiGeneralConnections apiRedemptionConnections'),
            ...pick(e, 'javaVersion dockerServerVersion dockerCpuCount dockerMemoryBytes sqlAdmissionMode sqlFeedbackPolicy directBurstWaitMs'),
            ...pick(r, 'burstRate hotWindowDurationSeconds mixedSeconds resultProtocol') },
        checks: { ...pick(r, 'consistent missingAccepted pendingOrUnknown queryMismatch missingOrMismatchedHotFacts missingOrMismatchedBusinessFacts'),
            ...pick(r.routing, 'misrouted missingId duplicateId resultRoleMismatch'), integrityAlerts: r.applicationAudit.integrityAlerts,
            issueAuditComplete: r.localIssueAudit.complete, timelineMinusPlan: claim.all.requests - r.plannedHot },
        delivery: { ...pick(r, 'plannedHot sentHot sentInHotWindow notSentHot accepted issued rateLimitedHot twoSecondTargetMet'),
            ...pick(hot, 'detailsVerified eligibleWithinTwoSeconds'),
            sentBySecond: r.hotSendsBySecond,
            receiptP95Ms: hot.planToReceipt?.p95Ms ?? null, commitP95Ms: hot.planToCommit?.p95Ms ?? null,
            detailP95Ms: hot.planToDetail?.p95Ms ?? null,
            receiptToFirstGetP95Ms: r.livePolling?.allHandoffs?.receiptToFirstGet?.p95Ms ?? null,
            firstGetToBodyP95Ms: r.livePolling?.allHandoffs?.firstGetToBody?.p95Ms ?? null },
        store: { ...store, peakRedeemP95Ms: r.hotWindowRedemption?.successfulP95Ms ?? null,
            supplierVoucherP95Ms: r.supplierRequestToVoucherP95Ms ?? null },
        recovery: pick(r.gatewayExercise, 'redemptions redeemP95Ms oldUrl blockedPost recoveryReads recoveryMs isolatedRead campaignRecoveryMs'),
        ...(r.acceptanceExercise ? { acceptanceExercise: r.acceptanceExercise } : {}),
        ...(r.resultReads ? {
            resultReads: r.resultReads,
            waitMetrics: r.waitMetrics,
            voucherMetrics: r.resultVoucherMetrics,
            publication: r.commitToPublicationMs,
            resultTraffic: resultTraffic(r.resourceWindow?.samples?.['queued-result-api.log'], r.hotWindowDurationSeconds)
        } : {}),
        claim
    };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
    try {
        const paths = process.argv.slice(2);
        if (!paths.length) throw Error('Missing run directories');
        const runs = [];
        for (const path of paths) runs.push(await readRun(path));
        console.log(JSON.stringify({
            notes: [
                '跨进程时钟未逐笔校正，负值保留，仅作定位。各段 P95 独立计算，不能相加。',
                'finishToAccept 从客户端写入本机传输层计至网关接入连接。Node 使用 connection 回调，Nginx 按连接年龄估算。gatewayLoopIntervals 统计 Node 日志中完整 15 秒采样段的事件循环最大延迟。',
                'fresh 和 reused 由网关连接序号区分。slow 为客户端发起到网关接收超过 500 ms 的申请，各段超时可重叠。',
                'socket、finish、headers 从客户端 HTTP 发起计时。tcp 从取得连接到建连完成，容器域名路径包括解析。缺测分位数为空。',
                'delivery 中的首次查询分位数来自原始报告的单调时钟。claim 中的查询分段来自逐笔时间线，旧版可能缺失。'
            ], runs
        }, null, 2));
    } catch {
        console.error('Expected gateway reports under .local/perf/queued-capacity-*/adaptive-3x250');
        process.exitCode = 1;
    }
}
