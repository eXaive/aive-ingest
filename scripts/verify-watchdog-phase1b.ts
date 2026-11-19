/**
 * Watchdog checks 10-13 and the 2026-11-19 amendments to checks 3, 5 and 9. Pure evaluators only: no database,
 * no network, no alerts. Fixtures replay production history read on 2026-11-19 (read-only):
 *   - mcp_tool_collection_runs eligible counts 2026-10-08..10-20 and 2026-11-03..11-13;
 *   - finished scan_runs windows containing discover rows 2026-10-08..10-19;
 *   - the 2026-10-20 discover log (30,720 endpoints, run never finished) and the 2026-11-18 audit's
 *     25,500-of-30,628 partial sweep;
 *   - UTC days with no tools/list capture (2026-10-07, 2026-11-09).
 *
 * Run: npx tsx scripts/verify-watchdog-phase1b.ts
 */
import assert from 'node:assert/strict';
import {
  judgeCoverage, judgeTargetCollapse, judgeReferenceSweep, judgeObservationKind, judgeDayRun,
  judgeLatestCacheRefresh, isOpenScanRunStatus, judgeAbandonedScanRuns,
} from '../workers/ingest-watchdog';

const H = 3_600_000;
const at = (iso: string) => Date.parse(iso);

// ── 10. COVERAGE_LOW ──────────────────────────────────────────────────────────
{
  const hollow = judgeCoverage('discover', 25_500, 30_628, at('2026-10-20T20:00:00Z'))!;
  assert.equal(hollow.kind, 'COVERAGE_LOW', '2026-10-19/20 hollow discover sweep (83%) is a breach');
  assert.match(hollow.detail, /25500 of 30628/);
  assert.equal(judgeCoverage('discover', 45_377, 46_022, at('2026-11-17T20:00:00Z')), null, 'a normal 2026-11-17 sweep (98.6%) is healthy');
  assert.equal(judgeCoverage('discover', 0, 0, 0)!.kind, 'COVERAGE_LOW', 'an empty denominator is not healthy');
  assert.equal(judgeCoverage('discover', null, 100, 0)!.kind, 'COVERAGE_UNREADABLE', 'unknown is never healthy');
  console.log('  [10] coverage: the October hollow sweep is COVERAGE_LOW; a normal day is not');
}

// ── 11. TARGET_COLLAPSE ───────────────────────────────────────────────────────
{
  // newest first, production values
  const oct19 = [198, 3187, 3187, 3187, 3187, 3187, 3187, 3135, 3070];
  const b = judgeTargetCollapse(oct19, '2026-10-19T15:19:19Z')!;
  assert.equal(b.kind, 'TARGET_COLLAPSE', '2026-10-19: 198 targets after 3,187 is a collapse');
  assert.equal(judgeTargetCollapse([198, 198, 3187, 3187, 3187, 3187, 3187, 3187], '2026-10-20T13:23:02Z')!.kind, 'TARGET_COLLAPSE', '2026-10-20 still collapsed (median 3,187)');
  // 2026-11-13 grew 6,601 -> 8,612 (a new gateway joined); growth is not collapse.
  assert.equal(judgeTargetCollapse([8612, 6601, 6470, 6303, 5711, 5626, 5560, 5473], '2026-11-13T16:43:35Z'), null);
  // 2026-11-10 after the missing 11-09 run: ordinary.
  assert.equal(judgeTargetCollapse([6303, 5711, 5626, 5560, 5473, 5374, 5256], '2026-11-10T16:48:05Z'), null);
  assert.equal(judgeTargetCollapse([10, 5000], null), null, 'too little history to call a collapse');
  console.log('  [11] target collapse: 2026-10-19 and 10-20 breach; the 2026-11-13 growth does not');
}

// ── 12. REFERENCE_SWEEP_STALE ─────────────────────────────────────────────────
{
  const lastFinished = at('2026-10-13T10:28:14Z'); // last finished discover-bearing scan_run before 10-19
  assert.equal(judgeReferenceSweep(at('2026-10-14T13:22:09Z'), lastFinished), null, '10-14: 27h old, within 36h');
  for (const start of ['2026-10-15T13:07:46Z', '2026-10-16T13:02:49Z', '2026-10-17T12:00:13Z', '2026-10-18T12:28:34Z']) {
    assert.equal(judgeReferenceSweep(at(start), lastFinished)!.kind, 'REFERENCE_SWEEP_STALE', `${start}: tools ran on the 2026-10-13 sweep`);
  }
  // 10-19: the selector found a finished scan_run at 10:39Z whose window held a sliver of discover rows. "Fresh"
  // by age; check 11 (TARGET_COLLAPSE) is what catches that day. Both checks are needed.
  assert.equal(judgeReferenceSweep(at('2026-10-19T15:19:19Z'), at('2026-10-19T10:39:25Z')), null);
  assert.equal(judgeReferenceSweep(at('2026-11-17T18:39:20Z'), at('2026-11-17T12:24:48Z')), null, 'a normal day');
  assert.equal(judgeReferenceSweep(at('2026-11-17T18:39:20Z'), null)!.kind, 'REFERENCE_SWEEP_STALE', 'no reference sweep at all');
  console.log('  [12] reference sweep: 2026-10-15..10-18 breach (51-123h old); 10-19 is caught by [11] instead');
}

// ── 13. OBSERVATION_STALE / OBSERVATION_DAY_MISSING ──────────────────────────
{
  // tools/list on 2026-11-10 at 20:00Z: captures on 11-08 and 11-10, none on 11-09.
  const nov10 = judgeObservationKind('tools', at('2026-11-10T18:13:00Z'), new Set(['2026-11-08', '2026-11-10']), at('2026-11-10T20:00:00Z'));
  assert.deepEqual(nov10.map((b) => b.kind), ['OBSERVATION_DAY_MISSING']);
  assert.match(nov10[0].detail, /2026-11-09/);
  assert.match(nov10[0].detail, /not a day without change/, 'a missing day is never presented as zero change');
  // ... and still reported the next day (it is in the two-day window), then ages out.
  assert.deepEqual(judgeObservationKind('tools', at('2026-11-11T18:00:00Z'), new Set(['2026-11-10', '2026-11-11']), at('2026-11-11T20:00:00Z')).map((b) => b.detail.includes('2026-11-09')), [true]);
  assert.deepEqual(judgeObservationKind('tools', at('2026-11-12T18:00:00Z'), new Set(['2026-11-10', '2026-11-11', '2026-11-12']), at('2026-11-12T20:00:00Z')), []);
  // 2026-10-07: no tools run.
  assert.equal(judgeObservationKind('tools', at('2026-10-08T15:30:00Z'), new Set(['2026-10-06', '2026-10-08']), at('2026-10-08T20:00:00Z'))[0].kind, 'OBSERVATION_DAY_MISSING');
  // Stale: nothing for 40h.
  const stale = judgeObservationKind('reachability', at('2026-11-18T04:00:00Z'), new Set(['2026-11-17', '2026-11-18']), at('2026-11-19T20:00:00Z'));
  assert.ok(stale.some((b) => b.kind === 'OBSERVATION_STALE'));
  assert.equal(judgeObservationKind('prompts', null, new Set(), at('2026-11-19T20:00:00Z'))[0].kind, 'OBSERVATION_STALE');
  console.log('  [13] observations: 2026-11-09 and 2026-10-07 are reported as missing days; stale kinds are breaches');
}

// ── 5 (amended). Resumable daily probe runs ──────────────────────────────────
{
  const now = at('2026-11-19T15:00:00Z');
  const base = { state: 'RUNNING', scheduledFor: '2026-11-19T00:00:00Z', startedMs: at('2026-11-19T07:05:00Z') };
  assert.equal(judgeDayRun({ ...base, lastActivityMs: at('2026-11-19T13:00:00Z') }, now), null, 'an active day run between invocations is healthy');
  assert.equal(judgeDayRun({ ...base, lastActivityMs: at('2026-11-19T08:30:00Z') }, now)!.kind, 'PROBE_DAY_RUN_STALLED', 'no progress for 6.5h = lost continuation');
  assert.equal(judgeDayRun({ ...base, scheduledFor: '2026-11-18T00:00:00Z', lastActivityMs: now - H }, at('2026-11-19T07:00:01Z'))!.kind, 'PROBE_DAY_RUN_OVERDUE', 'still RUNNING 7h after its day ended');
  assert.equal(judgeDayRun({ ...base, state: 'COMPLETE', lastActivityMs: null }, now), null, 'terminal states go to the shared judge');
  console.log('  [5] daily probe runs: active = healthy; stalled and overdue are breaches');
}

// ── 3 (amended) and 9 (amended) ──────────────────────────────────────────────
{
  assert.equal(judgeLatestCacheRefresh('dashboard', 1, 3, '2026-11-13T13:11:14Z')!.kind, 'LATEST_CACHE_REFRESH_FAILED', 'the 2026-11-13 single failure is no longer silent');
  assert.equal(judgeLatestCacheRefresh('dashboard', 0, 3, null), null);
  assert.equal(judgeLatestCacheRefresh('dashboard', 3, 3, null), null, 'three in a row is the existing CACHE_REFRESH_FAILURES breach');
  assert.equal(isOpenScanRunStatus('running'), true);
  assert.equal(isOpenScanRunStatus('batch running run=11111111-1111-4111-8111-111111111111 inv=1 hb=2026-11-19T00:00:00Z'), true);
  assert.equal(isOpenScanRunStatus('batch done run=x'), false);
  const now = at('2026-11-19T20:00:00Z');
  const row = (iso: string, status: string) => ({ started_at: iso, started_ms: String(at(iso)), status });
  const b = judgeAbandonedScanRuns([row('2026-11-19T07:00:00Z', 'batch running run=11111111-1111-4111-8111-111111111111 inv=1 hb=2026-11-19T07:01:00Z'), row('2026-11-19T18:00:00Z', 'running')], now)!;
  assert.match(b.detail, /^1 scan_runs row/, 'an open batch past 4h counts; a 2h-old legacy row does not');
  console.log('  [3]/[9] single cache failure reported; open daily batches count as abandoned past 4h');
}

// ── Discover-only reference sweep (2026-11-19) ────────────────────────────────
{
  const { readFileSync } = require('node:fs') as typeof import('node:fs');
  const tools = readFileSync('workers/collect-mcp-tools.ts', 'utf8');
  const wd = readFileSync('workers/ingest-watchdog.ts', 'utf8');
  const filter = "s.status ~ '^(ok|error) attempted=' AND s.status !~ ' SMOKE'";
  assert.equal(tools.split(filter).length - 1, 2, 'both loadTargets queries (target set and reference age) use the discover-only rule');
  assert.ok(wd.includes(filter), 'the watchdog judges the same reference sweep the collector uses');
  // The 2026-10-19 pick was a registry run ('success phase=delta...'): no longer eligible.
  const re = /^(ok|error) attempted=/;
  assert.equal(re.test('success phase=delta->delta stop=complete'), false);
  assert.equal(re.test('ok attempted=27643 written=27643'), true);
  assert.equal(re.test('failed attempted=8 written=8 ABORTED: x'), false, 'aborted sweeps are not a reference');
  console.log('  [ref] discover-only reference selector in collector and watchdog');
}
console.log('Watchdog Phase 1B contract: passed');
