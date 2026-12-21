/**
 * Verifier: Protocol Watch collection recovery (2026-12-21). Offline: fake fetch, in-memory store, no database, no network.
 *
 * Covers the 2026-12-15..12-21 incident end to end:
 *   1. a missing source (upstream deletion, HTTP 404) makes a PARTIAL run that is named, not silent;
 *   2. the upstream change: the shipped catalogue retires tempoxyz/mpp:schemas/mpp-proxy.json and never fetches it,
 *      and a hand edit that re-allows it without a re-export is refused;
 *   3. repeated partial runs (the real receipts) halt collection, and the halt is now a red, explicit guard result;
 *   4. recovery: an ACK of the reviewed run resumes, a clean run stays clean, and a NEW pair of partials halts again
 *      (the ACK never disarms the guard);
 *   5. freshness: a full run over the shipped catalogue is COLLECTED_COMPLETE (25 of 25), a repeat slot is a no-op,
 *      and an expired or missing window stays a green intended stop while a bad window is red.
 * Run: npx tsx scripts/verify-protocol-watch-recovery.ts
 */
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { automatedSources, catalogueVersionOf, loadCatalogue, parseCatalogue, type WatchCatalogue } from '../lib/protocolWatch/catalogue';
import { collectionReport, collectionState, runWatch } from '../lib/protocolWatch/engine';
import { GITHUB_RATE_FLOOR, WatchHttp } from '../lib/protocolWatch/http';
import { MemoryWatchStore } from '../lib/protocolWatch/store';
import { decideTrial, guardReport, guardSurface, latchedStop, type TrialRun } from '../lib/protocolWatch/trialGuard';
import { setSsrfTestPolicy } from '../lib/net/ssrfGuard';

const root = join(__dirname, '..');
let n = 0;
const ok = (msg: string) => { n++; console.log(`  ✓ ${msg}`); };
setSsrfTestPolicy({ lookup: async (h) => (h === 'api.github.com' ? ['140.82.112.6'] : h === 'datatracker.ietf.org' ? ['104.16.44.99'] : ['93.184.216.34']) });

const MPP = 'github-file:tempoxyz/mpp:schemas/mpp-proxy.json';
const json = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json', 'x-ratelimit-remaining': '4000' } });
/** Answers every catalogued GitHub repository and IETF draft; the deleted MPP file answers 404 (as upstream does). */
function upstream(opts: { failRepo?: string } = {}) {
  const calls: string[] = [];
  const impl = (async (input: string) => {
    const url = new URL(input); calls.push(url.href);
    if (url.hostname === 'datatracker.ietf.org') {
      const name = url.pathname.split('/').filter(Boolean).pop()!;
      return json({ name, rev: '01', title: name, time: '2026-12-01T00:00:00Z', expires: '2027-06-01T00:00:00Z' });
    }
    const m = /^\/repos\/([^/]+\/[^/]+)(\/releases|\/tags|\/contents\/.+)?$/.exec(url.pathname);
    if (!m) return json({ message: 'Not Found' }, 404);
    if (m[2]?.startsWith('/contents/')) return json({ message: 'Not Found' }, 404);
    if (opts.failRepo && m[1].toLowerCase() === opts.failRepo) return json({ message: 'Not Found' }, 404);
    if (m[2] === '/releases' || m[2] === '/tags') return json([]);
    return json({ full_name: m[1], archived: false, disabled: false, default_branch: 'main', license: { spdx_id: 'Apache-2.0' } });
  }) as unknown as typeof fetch;
  return { impl, calls };
}
const http = (impl: typeof fetch) => new WatchHttp(200, { fetchImpl: impl, sleep: async () => undefined, githubRateFloor: GITHUB_RATE_FLOOR });
const run = (runKey: string, status: TrialRun['status'], observationsWritten: number, startedAt: string): TrialRun => ({ runKey, status, observationsWritten, startedAt });

// The real receipts (protocol_watch_runs, read 2026-12-21).
const r1213 = run('schedule:2026-12-13t00', 'SUCCEEDED', 0, '2026-12-13T05:14:49.383Z');
const r1214 = run('schedule:2026-12-14t00', 'SUCCEEDED', 4, '2026-12-14T04:25:27.511Z');
const r1215 = run('schedule:2026-12-15t00', 'PARTIAL', 5, '2026-12-15T10:51:26.809Z');
const r1216 = run('schedule:2026-12-16t00', 'PARTIAL', 3, '2026-12-16T06:35:52.745Z');
const incident = [r1216, r1215, r1214, r1213];
const now = new Date('2026-12-21T21:41:25Z');

async function main(): Promise<void> {
  console.log('protocol watch recovery');

  // ── 1. Missing source: the pre-retirement catalogue (MPP still ALLOWED) reproduces the incident run exactly. ──
  const shipped = loadCatalogue();
  const before = (() => {
    const sources = shipped.sources.map((s) => (s.sourceId === MPP ? { ...s, gate: 'ALLOWED' as const } : s));
    const body = { schema: shipped.schema, reviewedOn: shipped.reviewedOn, sources };
    return parseCatalogue({ ...body, version: catalogueVersionOf(body) });
  })();
  assert.equal(automatedSources(before).length, 26, 'pre-retirement catalogue plans 26 sources, as the incident runs did');
  const up1 = upstream();
  const incidentRun = await runWatch({ catalogue: before, store: new MemoryWatchStore(), http: http(up1.impl), runKey: 'manual:incident-replay', trigger: 'manual' });
  assert.equal(incidentRun.status, 'PARTIAL');
  const miss = incidentRun.outcomes.filter((o) => o.outcome !== 'SUCCESS');
  assert.deepEqual(miss.map((o) => [o.sourceId, o.outcome, o.detail]), [[MPP, 'UNAVAILABLE', 'HTTP_404']], 'exactly the deleted file is unavailable');
  const cr1 = collectionReport(incidentRun);
  assert.equal(cr1.state, 'COLLECTED_PARTIAL');
  assert.match(cr1.annotation ?? '', /^::warning title=Protocol Watch PARTIAL \(1 of 26\)::github-file:tempoxyz\/mpp:schemas\/mpp-proxy\.json UNAVAILABLE HTTP_404\./, 'the PARTIAL names the failing source in a warning annotation');
  assert.ok(cr1.summary.some((l) => /second consecutive PARTIAL run halts collection/.test(l)), 'the summary says what a second PARTIAL will do');
  ok('missing source: the incident replays as PARTIAL 25/26 with the deleted file named (warning annotation + summary), never silent');

  // ── 2. Upstream change: the shipped catalogue retires the file; it is never fetched and cannot be re-allowed by hand. ──
  const mpp = shipped.sources.find((s) => s.sourceId === MPP)!;
  assert.equal(mpp.gate, 'RETIRED_UPSTREAM_REMOVED', 'MPP proxy file retired');
  assert.equal(shipped.version, '74062e96c0355ed55282747e32608efd5ac9585b0017dba984e5797c67a929ec', 'catalogue matches the platform pin (lib/protocols/protocolWatchCatalogue.ts)');
  assert.equal(automatedSources(shipped).length, 25, 'the retired source is not planned');
  assert.ok(!automatedSources(shipped).some((s) => s.sourceId === MPP));
  const handEdited = JSON.parse(readFileSync(join(root, 'config', 'protocol-watch-sources.v1.json'), 'utf8')) as WatchCatalogue;
  handEdited.sources = handEdited.sources.map((s) => (s.sourceId === MPP ? { ...s, gate: 'ALLOWED' } : s));
  assert.throws(() => parseCatalogue(handEdited), /does not match its version/, 'a hand edit back to ALLOWED is refused (re-export from the platform only)');
  assert.throws(() => parseCatalogue({ ...handEdited, sources: handEdited.sources.map((s) => (s.sourceId === MPP ? { ...s, gate: 'RETIRED' } : s)) }), /unknown method or gate/, 'an unknown gate is refused');
  ok('upstream change: tempoxyz/mpp proxy file RETIRED_UPSTREAM_REMOVED, 25 planned, sourceId kept, re-allowing needs a platform re-export');

  // ── 3. Repeated partial runs: the real receipts latch, and the latch is now red and explicit. ──
  for (const standing of [true, false]) {
    const d = decideTrial({ now, untilRaw: standing ? undefined : '2026-12-30T00:00:00Z', standing, runs: incident });
    assert.equal(d.proceed, false); assert.equal(d.code, 'TWO_CONSECUTIVE_PARTIAL', `standing=${standing}: standing never bypasses a latch`);
  }
  const halted = decideTrial({ now, untilRaw: undefined, standing: true, runs: incident });
  const hr = guardReport(halted, incident);
  assert.equal(hr.surface, 'HALTED_NEEDS_REVIEW'); assert.equal(hr.exitCode, 2, 'a latched stop is a red run (own Workflow Failure Alert issue)');
  assert.match(hr.annotation ?? '', /^::error title=Protocol Watch halted \(TWO_CONSECUTIVE_PARTIAL\)::/);
  assert.ok(hr.summary.some((l) => l.includes('evidence is STALE: nothing has been collected since 2026-12-16T06:35:52.745Z')), 'the halt says since when evidence is stale');
  assert.ok(hr.summary.some((l) => /set PROTOCOL_WATCH_TRIAL_ACK to the reviewed run_key/.test(l)), 'the halt says how to resume');
  ok('repeated partials: the real 12-15/12-16 receipts halt (standing or not); the guard result is HALTED_NEEDS_REVIEW, exit 2, stale-since named');

  // ── 4. Recovery: ACK resumes; a clean run stays clean; a NEW pair of partials halts again. ──
  const ACK = 'schedule:2026-12-16t00';
  const resumed = decideTrial({ now, untilRaw: undefined, standing: true, ackRunKey: ACK, runs: incident });
  assert.equal(resumed.proceed, true); assert.equal(guardReport(resumed, incident, ACK).exitCode, 0);
  assert.equal(guardSurface(resumed.code), 'COLLECT');
  // Existing semantics (unchanged): an ACK ignores that run and every older one. ACKing the older partial leaves one
  // partial in view, which is not a pair; the procedure ACKs the NEWEST reviewed run so nothing unreviewed is waived.
  assert.equal(decideTrial({ now, untilRaw: undefined, standing: true, ackRunKey: 'schedule:2026-12-15t00', runs: incident }).proceed, true, 'ACK of the older partial leaves a single partial (not a latch)');
  assert.equal(decideTrial({ now, untilRaw: undefined, standing: true, ackRunKey: 'schedule:2026-12-14t00', runs: incident }).code, 'TWO_CONSECUTIVE_PARTIAL', 'an ACK older than both partials covers neither');
  assert.equal(decideTrial({ now, untilRaw: undefined, standing: true, ackRunKey: 'schedule:2026-12-21t00', runs: incident }).code, 'TWO_CONSECUTIVE_PARTIAL', 'an ACK naming a run that does not exist changes nothing');
  // The first collection after release, over the shipped (retired) catalogue: complete.
  const up2 = upstream();
  const recovery = await runWatch({ catalogue: shipped, store: new MemoryWatchStore(), http: http(up2.impl), runKey: 'schedule:2026-12-22t00', trigger: 'schedule' });
  assert.equal(recovery.status, 'SUCCEEDED'); assert.equal(collectionState(recovery), 'COLLECTED_COMPLETE');
  assert.ok(!up2.calls.some((u) => u.includes('/repos/tempoxyz/mpp')), 'the retired file is never requested');
  const afterRecovery = [run('schedule:2026-12-22t00', 'SUCCEEDED', 0, '2026-12-22T02:00:00Z'), ...incident];
  assert.equal(decideTrial({ now: new Date('2026-12-22T13:15:00Z'), untilRaw: undefined, standing: true, ackRunKey: ACK, runs: afterRecovery }).proceed, true, 'a clean run after the ACK keeps collecting');
  const onePartial = [run('schedule:2026-12-22t12', 'PARTIAL', 0, '2026-12-22T14:00:00Z'), ...afterRecovery];
  assert.equal(decideTrial({ now: new Date('2026-12-23T01:15:00Z'), untilRaw: undefined, standing: true, ackRunKey: ACK, runs: onePartial }).proceed, true, 'one new partial is a warning, not a halt');
  const twoPartials = [run('schedule:2026-12-23t00', 'PARTIAL', 0, '2026-12-23T02:00:00Z'), ...onePartial];
  assert.equal(decideTrial({ now: new Date('2026-12-23T13:15:00Z'), untilRaw: undefined, standing: true, ackRunKey: ACK, runs: twoPartials }).code, 'TWO_CONSECUTIVE_PARTIAL', 'the ACK never disarms the guard: two new partials halt again');
  assert.equal(latchedStop(twoPartials, ACK)?.code, 'TWO_CONSECUTIVE_PARTIAL', 'the watchdog (same latchedStop) agrees');
  ok('recovery: ACK of the reviewed run resumes; first post-release run COLLECTED_COMPLETE without touching tempoxyz/mpp; a new partial pair halts again');

  // ── 5. Freshness: complete vs partial vs no-op vs intended/bad stops are all distinguishable. ──
  const store = new MemoryWatchStore();
  const fresh = await runWatch({ catalogue: shipped, store, http: http(upstream().impl), runKey: 'manual:fresh-1', trigger: 'manual' });
  const fr = collectionReport(fresh);
  assert.equal(fr.state, 'COLLECTED_COMPLETE'); assert.equal(fr.annotation, null, 'a clean run raises no annotation');
  assert.ok(fr.summary.some((l) => l.startsWith('- sources read this run: 25 of 25 planned')), 'complete means every planned source was read this run');
  const again = await runWatch({ catalogue: shipped, store, http: http(upstream().impl), runKey: 'manual:fresh-1', trigger: 'manual' });
  assert.equal(collectionState(again), 'NOOP_SLOT_ALREADY_FINISHED'); assert.match(collectionReport(again).annotation ?? '', /nothing was collected by this run/);
  const partialRun = await runWatch({ catalogue: shipped, store: new MemoryWatchStore(), http: http(upstream({ failRepo: 'a2aproject/a2a' }).impl), runKey: 'manual:partial', trigger: 'manual' });
  assert.equal(collectionState(partialRun), 'COLLECTED_PARTIAL');
  assert.equal(collectionState({ status: 'FAILED' }), 'COLLECTION_FAILED');
  const states = new Set([fr.state, collectionState(again), collectionState(partialRun), 'COLLECTION_FAILED', hr.surface]);
  assert.equal(states.size, 5, 'complete, no-op, partial, failed and halted are five different states');
  // Guard surfaces for window decisions.
  assert.equal(guardReport(decideTrial({ now, untilRaw: undefined, runs: [] })).surface, 'STOPPED_BY_DESIGN');
  assert.equal(guardReport(decideTrial({ now, untilRaw: '2026-11-21T02:25:15Z', runs: [] })).exitCode, 0, 'an expired trial is an intended stop: green, as designed');
  assert.equal(guardReport(decideTrial({ now, untilRaw: '2026-12-22', runs: [] })).exitCode, 2, 'an invalid window is red (misconfigured)');
  assert.equal(guardReport(decideTrial({ now, untilRaw: '2027-03-01T00:00:00Z', runs: [] })).surface, 'MISCONFIGURED', 'a window beyond 15 days is misconfigured');
  // The guard script end to end (window-only decisions never connect to a database).
  const dir = mkdtempSync(join(tmpdir(), 'pw-recovery-'));
  for (const [label, untilRaw, code, exit, state] of [['no window', '', 'NO_TRIAL_WINDOW', 0, 'STOPPED_BY_DESIGN'], ['invalid', '2026-12-22', 'INVALID_TRIAL_WINDOW', 2, 'MISCONFIGURED']] as const) {
    const out = join(dir, `o-${label.replace(/\W/g, '')}`); const summary = join(dir, `s-${label.replace(/\W/g, '')}`);
    const r = spawnSync(process.execPath, [join(root, 'node_modules', 'tsx', 'dist', 'cli.mjs'), join(root, 'scripts', 'protocol-watch-trial-guard.ts')],
      { env: { ...process.env, GITHUB_OUTPUT: out, GITHUB_STEP_SUMMARY: summary, PROTOCOL_WATCH_TRIAL_UNTIL: untilRaw, PROTOCOL_WATCH_STANDING: '', AIVE_INGEST_DATABASE_URL: '' }, encoding: 'utf8' });
    assert.equal(r.status, exit, `${label}: exit ${exit} (${r.stderr})`);
    const o = readFileSync(out, 'utf8');
    assert.match(o, /^proceed=false$/m); assert.match(o, new RegExp(`^code=${code}$`, 'm')); assert.match(o, new RegExp(`^collection_state=${state}$`, 'm'));
    assert.match(readFileSync(summary, 'utf8'), new RegExp(`collection state: \\*\\*${state}\\*\\*`));
  }
  ok('freshness: COLLECTED_COMPLETE (25/25, no annotation), NOOP, PARTIAL, FAILED and HALTED are distinct; intended stops green, bad windows red; guard script emits collection_state');

  console.log(`protocol watch recovery: ${n} checks passed`);
}

main().then(() => process.exit(0), (err) => { console.error(err); process.exit(1); });
