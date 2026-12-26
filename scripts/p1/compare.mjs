// Recompute the full ABBA comparison from the raw rounds before exporting any evidence.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { basename, join } from 'node:path';
import { summarize } from './report.mjs';

const dir = process.argv[2];
const sha = data => createHash('sha256').update(data).digest('hex');
const manifest = JSON.parse(await readFile(join(dir, 'manifest.json')));
assert.equal(manifest.smoke, false);
assert.deepEqual(manifest.order, ['node','nginx','nginx','node']);
assert.equal(manifest.clientVersion, '22.14.0');
const rounds = [];
for (const rate of manifest.fresh) {
    for (const path of manifest.paths) {
        for (const gateway of manifest.order) {
            const name = [String(rounds.length + 1).padStart(2, '0'), path, rate, gateway].join('-');
            const load = file => readFile(join(dir, name, file), 'utf8');
            const [meta, csv, resources, saved] = await Promise.all(
                ['run.json','timeline.csv','resources.json','summary.json'].map(load));
            const run = JSON.parse(meta);
            assert.deepEqual([run.seconds,run.leadSeconds,run.hotSeconds,run.querySlots,run.fresh],
                [60,20,10,96,rate], name);
            const result = summarize(run, csv, gateway, path, JSON.parse(resources));
            result.hashes = { timeline: sha(csv), run: sha(meta), resources: sha(resources) };
            assert.deepEqual(result, JSON.parse(saved), name);
            const hot = run.resources.filter(x => x.ms >= 20000 && x.ms < 30000);
            const r = result.resources;
            assert.ok(hot.length && r.listenQueue.n >= 2 && r.gatewayCores > 0 && r.backendCores > 0, name);
            r.driverCpuPeak = Math.max(...hot.map(x => x.driver));
            rounds.push({ name, ...result });
        }
    }
}
console.log(JSON.stringify({ directory: basename(dir), manifest, rounds }));
