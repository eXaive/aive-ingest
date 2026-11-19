/**
 * Hollow-exit guard (lib/ingest/hollowGuard.ts) and run-record judgement (lib/ingest/runRecord.ts).
 *
 *  - Spawns REAL child processes: one whose main promise never settles while the event loop drains (the
 *    2026-10-14..10-28 discover signature, which exited 0), one that settles normally, one that rejects.
 *  - Judges run records for every outcome the workflows' "Verify run record" post-step can meet.
 *  - Asserts every MCP worker entrypoint is wrapped by runWorkerMain (static check).
 *
 * No database, no network. Run: npx tsx scripts/verify-hollow-guard.ts
 */
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { readFileSync, writeFileSync, mkdtempSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { judgeRunRecord } from '../lib/ingest/runRecord';

const guardPath = join(process.cwd(), 'lib', 'ingest', 'hollowGuard.ts').replace(/\\/g, '/');
const dir = mkdtempSync(join(tmpdir(), 'hollow-guard-'));
function child(body: string): { status: number | null; out: string } {
  const f = join(dir, `c${Math.random().toString(36).slice(2)}.ts`);
  writeFileSync(f, `import { runWorkerMain } from '${guardPath}';\n${body}\n`);
  const r = spawnSync(process.execPath, ['--import', 'tsx', f], { encoding: 'utf8' });
  return { status: r.status, out: `${r.stdout}${r.stderr}` };
}

// 1. Never settles, nothing keeps the loop alive: exit 1 + HOLLOW_EXIT (was exit 0 in production).
const hollow = child(`runWorkerMain('fixture-hollow', () => new Promise<void>(() => { /* never settles */ })).then(() => process.exit(0));`);
assert.equal(hollow.status, 1, `hollow exit must be 1, got ${hollow.status}: ${hollow.out}`);
assert.match(hollow.out, /HOLLOW_EXIT/);
// 2. Settles normally and the worker chooses exit 0: unchanged.
const normal = child(`runWorkerMain('fixture-ok', async () => 42).then(() => { process.exitCode = 0; });`);
assert.equal(normal.status, 0, normal.out); assert.doesNotMatch(normal.out, /HOLLOW_EXIT/);
// 3. Rejects; the worker's own catch picks exit 1: unchanged, and not mislabelled hollow.
const rejected = child(`runWorkerMain('fixture-err', async () => { throw new Error('x'); }).catch(() => { process.exitCode = 1; });`);
assert.equal(rejected.status, 1); assert.doesNotMatch(rejected.out, /HOLLOW_EXIT/);
console.log('  hollow guard: never-settled main -> exit 1 HOLLOW_EXIT; settled/rejected mains keep their own exit codes');

// Run-record judgement.
const RUN = '11111111-1111-4111-8111-111111111111';
const daily = (over: Record<string, unknown>) => ({ worker: 'probe-mcp-endpoints', mode: 'daily', outcome: 'CONTINUE', probeRunId: RUN, scanRunId: RUN, invocation: 1, storedBefore: 0, storedAfter: 40_000, remainingAfter: 6_000, continuationRequested: true, errors: 0, ...over });
const closedBatch = { finished: true, status: 'batch done run=x' };
assert.equal(judgeRunRecord(null, {}).code, 'RUN_RECORD_MISSING', 'no record = the worker never reached its end');
assert.equal(judgeRunRecord(daily({}), { probeRun: { state: 'RUNNING' }, scanRun: closedBatch, storedRowsForRun: 40_000 }).ok, true, 'a continuation that stored rows is legitimate');
assert.equal(judgeRunRecord(daily({ storedAfter: 0 }), { probeRun: { state: 'RUNNING' }, scanRun: closedBatch, storedRowsForRun: 0 }).code, 'NO_PROGRESS', 'zero progress with work left is a stall');
assert.equal(judgeRunRecord(daily({}), { probeRun: { state: 'RUNNING' }, scanRun: { finished: false, status: 'batch running run=x' }, storedRowsForRun: 40_000 }).code, 'BATCH_NOT_CLOSED');
assert.equal(judgeRunRecord(daily({}), { probeRun: { state: 'RUNNING' }, scanRun: closedBatch, storedRowsForRun: 10 }).code, 'ROWS_NOT_FOUND', 'claims must match the database');
assert.equal(judgeRunRecord(daily({ outcome: 'COMPLETE', remainingAfter: 0 }), { probeRun: { state: 'RUNNING' }, scanRun: closedBatch, storedRowsForRun: 40_000 }).code, 'STATE_MISMATCH');
assert.equal(judgeRunRecord(daily({ outcome: 'OWNED_ELSEWHERE', probeRunId: null, scanRunId: null }), {}).ok, true);
assert.equal(judgeRunRecord(daily({ outcome: 'MAX_INVOCATIONS' }), {}).code, 'OUTCOME_MAX_INVOCATIONS');
assert.equal(judgeRunRecord(daily({ probeRunId: null }), {}).code, 'RUN_ID_MISSING');
// The October discover failure, had it reached the end: scan_run still running.
assert.equal(judgeRunRecord({ worker: 'discover-mcp-servers', outcome: 'COMPLETE', scanRunId: RUN, written: 25_500 }, { scanRun: { finished: false, status: 'running' } }).code, 'RUN_NOT_CLOSED');
assert.equal(judgeRunRecord({ worker: 'discover-mcp-servers', outcome: 'COMPLETE', scanRunId: RUN, written: 45_688 }, { scanRun: { finished: true, status: 'ok attempted=45688' } }).ok, true);
assert.equal(judgeRunRecord({ worker: 'collect-mcp-tools', outcome: 'COMPLETE', toolCollectionRunId: RUN, referenceSweepFinishedAt: null }, { toolRun: { state: 'RUNNING' } }).code, 'RUN_NOT_CLOSED');
assert.equal(judgeRunRecord({ worker: 'probe-mcp-endpoints', mode: 'single', outcome: 'COMPLETE', probeRunId: RUN, written: 1 }, { probeRun: { state: 'COMPLETE' } }).ok, true);
console.log('  run records: missing, stalled, unclosed, contradicted and unknown records all fail; legitimate states pass');

// Every MCP collection worker entrypoint is guarded.
for (const w of ['probe-mcp-endpoints', 'discover-mcp-servers', 'collect-mcp-tools', 'collect-mcp-resources', 'collect-mcp-prompts', 'ingest-mcp-registry', 'ingest-mcp-governance', 'ingest-watchdog']) {
  const src = readFileSync(join('workers', `${w}.ts`), 'utf8');
  assert.match(src, new RegExp(`runWorkerMain\\('${w}'`), `${w} entrypoint is wrapped`);
}
console.log('  entrypoints: all 8 MCP workers run under runWorkerMain');
console.log('Hollow guard + run record contract: passed');
