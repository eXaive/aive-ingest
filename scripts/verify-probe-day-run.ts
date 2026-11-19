/**
 * Verifier for the resumable daily reachability run (lib/mcp/probeDayRun.ts + workers/probe-mcp-endpoints.ts
 * probeMcpEndpointsDaily). Two parts:
 *
 *   1. PURE rules (always run): claim decisions, batch-status round trip, remaining-work planning, count
 *      invariants (every clause of mcp_probe_runs_count_reconciliation_check), exit codes, invocation sizing.
 *   2. DISPOSABLE POSTGRES (runs only when MCP_PHASE1_DISPOSABLE_PG_URL points at a loopback database): the real
 *      claim SQL, advisory lock, unique index and CHECK constraints, exercised through every interruption and
 *      overlap scenario. The schema below copies the production DDL for the four tables involved
 *      (aive-platform supabase/migrations/20260904035351 baseline + 20260904150000_mcp_probe_run_evidence).
 *      No network: the probe function is a fixture. Never point this at a hosted database; it DROPs its schema.
 *
 * Run: npx tsx scripts/verify-probe-day-run.ts
 */
import assert from 'node:assert/strict';
import { Pool } from 'pg';
import {
  batchStatus, parseBatchStatus, isLiveOwner, decideClaim, planRemaining, dayRunCounts, finishState,
  exitCodeFor, invocationsNeeded, maxInvocationsFrom, utcDayStart, endpointKey, LEASE_STALE_MS,
  MAX_INVOCATIONS_CEILING, MAX_DUPLICATE_REQUESTS_PER_TAKEOVER, SELF_FENCE_MS, HEARTBEAT_MS, DAILY_INSERT_CHUNK,
} from '../lib/mcp/probeDayRun';
import {
  probeMcpEndpointsDaily, type DailyDependencies, type ProbeRow, type ProbeRunProvenance,
} from '../workers/probe-mcp-endpoints';

const RUN = '11111111-1111-4111-8111-111111111111';

function assertCountsValid(c: ReturnType<typeof dayRunCounts>): void {
  assert.equal(c.eligible + c.excluded, c.expected, 'eligible + excluded = expected');
  assert.equal(c.attempted + c.notAttempted, c.completed, 'attempted + not_attempted = completed');
  assert.ok(c.completed <= c.eligible, 'completed <= eligible');
  assert.ok(c.persisted <= c.completed, 'persisted <= completed');
  assert.ok(c.failedInternal <= c.completed, 'failed_internal <= completed');
  assert.equal(c.persisted + c.failedInternal, c.completed, 'persisted + failed_internal = completed');
  for (const v of Object.values(c)) assert.ok(Number.isInteger(v) && v >= 0, 'non-negative integers');
}

function pureRules(): void {
  const now = Date.parse('2026-11-19T10:00:00Z');
  const hb = new Date(now - 60_000).toISOString();
  const s = batchStatus('running', RUN, 3, hb, 'x=1');
  assert.ok(!s.startsWith('ok probed='), 'batch rows never look like a legacy complete sweep');
  assert.deepEqual(parseBatchStatus(s), { state: 'running', runId: RUN, invocation: 3, heartbeatMs: Date.parse(hb) });
  assert.equal(parseBatchStatus('running'), null);
  assert.equal(parseBatchStatus('ok probed=5'), null);
  assert.equal(isLiveOwner({ status: s, finished_at: null }, now), true);
  assert.equal(isLiveOwner({ status: s, finished_at: '2026-11-19' }, now), false, 'a finished batch never owns');
  assert.equal(isLiveOwner({ status: batchStatus('running', RUN, 1, new Date(now - LEASE_STALE_MS - 1).toISOString()), finished_at: null }, now), false, 'stale heartbeat is not live');

  const live = { id: 'b', status: s, finished_at: null };
  assert.equal(decideClaim({ openBatches: [live], today: { id: RUN, state: 'RUNNING' }, invocationsSoFar: 1, maxInvocations: 6, nowMs: now }).kind, 'OWNED_ELSEWHERE');
  assert.deepEqual(decideClaim({ openBatches: [], today: null, invocationsSoFar: 0, maxInvocations: 6, nowMs: now }), { kind: 'OPEN', invocation: 1 });
  assert.equal(decideClaim({ openBatches: [], today: { id: RUN, state: 'COMPLETE' }, invocationsSoFar: 2, maxInvocations: 6, nowMs: now }).kind, 'ALREADY_COMPLETE');
  assert.equal(decideClaim({ openBatches: [], today: { id: RUN, state: 'PARTIAL' }, invocationsSoFar: 6, maxInvocations: 6, nowMs: now }).kind, 'DAY_CLOSED');
  assert.equal(decideClaim({ openBatches: [], today: { id: RUN, state: 'RUNNING' }, invocationsSoFar: 6, maxInvocations: 6, nowMs: now }).kind, 'MAX_INVOCATIONS');
  assert.deepEqual(decideClaim({ openBatches: [], today: { id: RUN, state: 'RUNNING' }, invocationsSoFar: 2, maxInvocations: 6, nowMs: now }), { kind: 'ADOPT', runId: RUN, invocation: 3 });

  const e = (i: number) => ({ serverId: `s${i}`, url: `https://h${i}.invalid/mcp` });
  const done = new Set([endpointKey(e(1)), endpointKey(e(2)), endpointKey(e(9))]); // e9 no longer eligible
  const plan = planRemaining([e(1), e(2), e(3), e(3), e(4)], done);
  assert.deepEqual(plan.remaining.map((x) => x.serverId), ['s3', 's4'], 'remaining = eligible minus stored, order kept, duplicates collapsed');
  assert.equal(plan.universe, 5, 'universe = 4 eligible-now + 1 stored-then-removed');
  assert.equal(plan.removedSinceStored, 1);

  const c = dayRunCounts({ universe: 5, storedRows: 3, storedAttempted: 2, lostThisInvocation: 1, lostAttempted: 1 });
  assertCountsValid(c);
  assert.equal(c.completed, 4);
  assertCountsValid(dayRunCounts({ universe: 2, storedRows: 3, storedAttempted: 3, lostThisInvocation: 0, lostAttempted: 0 }));

  assert.equal(finishState(0, 0), 'COMPLETE');
  assert.equal(finishState(1, 0), 'RUNNING', 'COMPLETE is impossible while eligible work remains');
  assert.equal(finishState(0, 1), 'RUNNING', 'COMPLETE is impossible while a probed row was lost');
  assert.equal(exitCodeFor('CONTINUE', 0), 0);
  assert.equal(exitCodeFor('OWNED_ELSEWHERE', 0), 0);
  assert.equal(exitCodeFor('MAX_INVOCATIONS', 0), 1);
  assert.equal(exitCodeFor('DAY_CLOSED', 0), 1);
  assert.equal(exitCodeFor('COMPLETE', 1), 1, 'persistence errors are always red');
  assert.equal(maxInvocationsFrom(undefined), 6);
  assert.equal(maxInvocationsFrom('99'), MAX_INVOCATIONS_CEILING);
  assert.equal(maxInvocationsFrom('nope'), 6);
  assert.equal(utcDayStart(Date.parse('2026-11-10T23:59:59.999Z')), '2026-11-10T00:00:00.000Z');

  // Duplicate-request bound per takeover and per day (ESTIMATE-free: arithmetic on the constants).
  assert.equal(MAX_DUPLICATE_REQUESTS_PER_TAKEOVER, (DAILY_INSERT_CHUNK - 1) + 8);
  assert.ok(SELF_FENCE_MS === LEASE_STALE_MS - 2 * HEARTBEAT_MS);
  // Every takeover needs a stale lease and consumes an invocation, so a day can see at most MAX_INVOCATIONS_CEILING of them.
  assert.equal(MAX_INVOCATIONS_CEILING * MAX_DUPLICATE_REQUESTS_PER_TAKEOVER, 1284);
  // Invocation sizing at the measured rate (7.3/s, concurrency 8) and a 95-min deadline (ESTIMATE).
  const sizing = [46_245, 67_500, 168_750, 337_500, 675_000].map((n) => [n, invocationsNeeded(n, 95)]);
  assert.deepEqual(sizing.map(([, k]) => k), [2, 2, 5, 9, 17]);
  console.log(`  pure rules: passed (invocations needed per day at 95 min: ${sizing.map(([n, k]) => `${n}→${k}`).join(', ')})`);
}

// ── disposable database part ─────────────────────────────────────────────────
const SCHEMA = `
DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public;
CREATE TABLE public.mcp_servers (id uuid PRIMARY KEY, name text NOT NULL UNIQUE, status text NOT NULL, remotes jsonb);
CREATE TABLE public.scan_runs (id uuid PRIMARY KEY DEFAULT gen_random_uuid(), started_at timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz, pages_fetched integer, servers_returned integer, status text NOT NULL DEFAULT 'running');
CREATE TABLE public.mcp_probe_runs (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(), started_at timestamptz NOT NULL, completed_at timestamptz, scheduled_for timestamptz,
  trigger_kind text NOT NULL CHECK (trigger_kind IN ('SCHEDULED', 'MANUAL')),
  state text NOT NULL CHECK (state IN ('RUNNING', 'COMPLETE', 'PARTIAL', 'FAILED', 'CANCELLED')),
  expected_endpoint_count integer NOT NULL DEFAULT 0 CHECK (expected_endpoint_count >= 0),
  eligible_endpoint_count integer NOT NULL DEFAULT 0 CHECK (eligible_endpoint_count >= 0),
  attempted_endpoint_count integer NOT NULL DEFAULT 0 CHECK (attempted_endpoint_count >= 0),
  completed_endpoint_count integer NOT NULL DEFAULT 0 CHECK (completed_endpoint_count >= 0),
  persisted_endpoint_count integer NOT NULL DEFAULT 0 CHECK (persisted_endpoint_count >= 0),
  not_attempted_endpoint_count integer NOT NULL DEFAULT 0 CHECK (not_attempted_endpoint_count >= 0),
  failed_internal_count integer NOT NULL DEFAULT 0 CHECK (failed_internal_count >= 0),
  excluded_endpoint_count integer NOT NULL DEFAULT 0 CHECK (excluded_endpoint_count >= 0),
  probe_vantage_id text NOT NULL, collector_environment text NOT NULL, collector_version text NOT NULL,
  probe_policy_version text NOT NULL, error_taxonomy_version text NOT NULL,
  external_workflow_run_id text, external_workflow_run_attempt integer, failure_code text, created_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT mcp_probe_runs_completion_time_check CHECK (completed_at IS NULL OR completed_at >= started_at),
  CONSTRAINT mcp_probe_runs_terminal_completion_check CHECK ((state = 'RUNNING' AND completed_at IS NULL) OR (state <> 'RUNNING' AND completed_at IS NOT NULL)),
  CONSTRAINT mcp_probe_runs_count_reconciliation_check CHECK (
    eligible_endpoint_count + excluded_endpoint_count = expected_endpoint_count
    AND attempted_endpoint_count + not_attempted_endpoint_count = completed_endpoint_count
    AND completed_endpoint_count <= eligible_endpoint_count
    AND persisted_endpoint_count <= completed_endpoint_count
    AND failed_internal_count <= completed_endpoint_count
    AND persisted_endpoint_count + failed_internal_count = completed_endpoint_count));
CREATE TABLE public.mcp_endpoint_probes (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(), server_id uuid NOT NULL REFERENCES public.mcp_servers(id), endpoint_url text NOT NULL,
  probed_at timestamptz NOT NULL, http_status integer, response_time_ms integer, error_class text NOT NULL, tls_valid boolean,
  redirect_target text, note text, probe_method text CHECK (probe_method IN ('HEAD','GET')), content_type text, response_headers jsonb,
  protocol_versions text[], discover_status text, discover_raw jsonb, version_source text,
  probe_run_id uuid REFERENCES public.mcp_probe_runs(id) ON DELETE RESTRICT,
  observation_kind text CHECK (observation_kind IS NULL OR observation_kind IN ('REACHABILITY', 'PROTOCOL_DISCOVERY')),
  CHECK ((probe_run_id IS NULL) OR (observation_kind IS NOT NULL)));
CREATE UNIQUE INDEX mcp_endpoint_probes_run_endpoint_kind_unique ON public.mcp_endpoint_probes (probe_run_id, server_id, endpoint_url, observation_kind) WHERE probe_run_id IS NOT NULL;
`;

const provenance: ProbeRunProvenance = { scheduledFor: null, triggerKind: 'SCHEDULED', collectorVersion: 'fixture-sha', externalWorkflowRunId: 'fixture', externalWorkflowRunAttempt: 1 };

function serverId(i: number): string { return `00000000-0000-4000-8000-${String(i).padStart(12, '0')}`; }

class Clock { constructor(public ms: number) {} now = () => new Date(this.ms); advance(ms: number) { this.ms += ms; } }

type FixtureProbe = (sid: string, url: string) => ProbeRow | Promise<ProbeRow>;
function deps(pool: Pool, clock: Clock, probe: FixtureProbe, opts: { insertFailAt?: number } = {}): DailyDependencies & { probes: string[] } {
  const probes: string[] = [];
  let insertCalls = 0;
  const query = (async (text: string, params?: unknown[]) => (await pool.query(text, params)).rows) as DailyDependencies['query'];
  const d: DailyDependencies & { probes: string[] } = {
    probes,
    query,
    insert: async (table, cols, rows, conflictTarget, conflictWhere) => {
      insertCalls++;
      if (opts.insertFailAt === insertCalls) throw Object.assign(new Error('fixture: connection reset by peer'), { code: 'ECONNRESET' });
      const width = cols.length; const values: unknown[] = [];
      const tuples = rows.map((row, r) => { values.push(...row); return `(${row.map((_, c) => `$${r * width + c + 1}`).join(',')})`; });
      const res = await pool.query(`INSERT INTO ${table} (${cols.join(',')}) VALUES ${tuples.join(',')} ON CONFLICT (${conflictTarget}) WHERE ${conflictWhere} DO NOTHING`, values);
      return res.rowCount ?? 0;
    },
    probe: async (sid, url) => { probes.push(url); return await probe(sid, url); },
    now: clock.now,
    sleep: async () => undefined,
    every: () => () => undefined, // heartbeats come from flushes in these fixtures
    transaction: async (fn) => {
      const client = await pool.connect();
      try {
        await client.query('BEGIN');
        const tx = (async (text: string, params?: unknown[]) => (await client.query(text, params)).rows) as DailyDependencies['query'];
        const out = await fn(tx); await client.query('COMMIT'); return out;
      } catch (err) { await client.query('ROLLBACK'); throw err; } finally { client.release(); }
    },
  };
  return d;
}

const okRow = (clock: Clock) => (sid: string, url: string): ProbeRow => ({
  server_id: sid, endpoint_url: url, probed_at: clock.now().toISOString(), http_status: 200, response_time_ms: 5,
  error_class: 'ok', tls_valid: true, redirect_target: null, note: null, probe_method: 'HEAD', content_type: null, response_headers: null,
});

async function seed(pool: Pool, n: number, from = 0): Promise<void> {
  const values: string[] = []; const params: unknown[] = [];
  for (let i = from; i < from + n; i++) {
    params.push(serverId(i), `io.fixture/s${String(i).padStart(6, '0')}`, JSON.stringify([{ url: `https://h${i}.invalid/mcp` }]));
    values.push(`($${params.length - 2}, $${params.length - 1}, 'active', $${params.length}::jsonb)`);
  }
  await pool.query(`INSERT INTO mcp_servers (id, name, status, remotes) VALUES ${values.join(',')}`, params);
}

async function runState(pool: Pool, id: string) {
  return (await pool.query(`SELECT state, failure_code, eligible_endpoint_count e, completed_endpoint_count c, persisted_endpoint_count p, failed_internal_count f FROM mcp_probe_runs WHERE id = $1`, [id])).rows[0];
}
async function storedFor(pool: Pool, id: string): Promise<{ rows: number; distinct: number }> {
  const r = (await pool.query(`SELECT count(*)::int rows, count(DISTINCT (server_id, endpoint_url))::int d FROM mcp_endpoint_probes WHERE probe_run_id = $1`, [id])).rows[0];
  return { rows: r.rows, distinct: r.d };
}

async function databaseScenarios(url: string): Promise<string[]> {
  const host = new URL(url).hostname;
  if (host !== '127.0.0.1' && host !== 'localhost') throw new Error(`refusing non-loopback database host ${host}`);
  const pool = new Pool({ connectionString: url, max: 4 });
  const passed: string[] = [];
  const reset = async () => { await pool.query(SCHEMA); };
  try {
    process.env.PROBE_DEADLINE_MINUTES = '95';
    delete process.env.PROBE_MAX_INVOCATIONS_PER_DAY;

    // A1 + A2 + A4: interruption BEFORE persistence (probe throws mid-chunk) then resume to COMPLETE; no duplicates.
    await reset(); await seed(pool, 1_200);
    const clock = new Clock(Date.parse('2026-11-10T07:00:00Z'));
    let n = 0;
    const crashy = deps(pool, clock, (sid, url) => { if (++n === 700) throw new Error('fixture: worker killed'); return okRow(clock)(sid, url); });
    await assert.rejects(() => probeMcpEndpointsDaily(crashy, provenance), /worker killed/);
    const r1 = (await pool.query(`SELECT id FROM mcp_probe_runs`)).rows[0].id as string;
    assert.equal((await runState(pool, r1)).state, 'RUNNING', 'an interrupted invocation leaves the day run RUNNING (recoverable)');
    const s1 = await storedFor(pool, r1);
    // Daily mode flushes every DAILY_INSERT_CHUNK rows: every full chunk before the crash survives (>= 600); the other
    // workers finish their in-flight probes cooperatively (<= 699 + 7).
    assert.ok(s1.rows >= 600 && s1.rows <= 706, `rows flushed before the crash survive (${s1.rows})`);
    assert.ok((await pool.query(`SELECT 1 FROM scan_runs WHERE status LIKE 'batch error run=${r1}%' AND finished_at IS NOT NULL`)).rowCount === 1, 'the crashed batch is closed as error, visibly');
    clock.advance(30 * 60_000);
    const resume = deps(pool, clock, okRow(clock));
    const rec2 = await probeMcpEndpointsDaily(resume, provenance);
    assert.equal(rec2.outcome, 'COMPLETE');
    assert.equal(rec2.probeRunId, r1, 'the second invocation adopts the same day run');
    assert.equal(resume.probes.length, 1_200 - s1.rows, 'only endpoints without a stored row are requested again');
    const s2 = await storedFor(pool, r1);
    assert.deepEqual(s2, { rows: 1_200, distinct: 1_200 }, 'every eligible endpoint stored exactly once');
    const st2 = await runState(pool, r1);
    assert.deepEqual([st2.state, st2.e, st2.c, st2.p, st2.f], ['COMPLETE', 1_200, 1_200, 1_200, 0]);
    passed.push('A1 interrupted collection resumes without lost endpoints', 'A2 duplicate stored rows prevented (unique index; 1,200 rows = 1,200 distinct)');
    // Direct duplicate attempt is a no-op through the same ON CONFLICT path.
    const dup = await pool.query(`INSERT INTO mcp_endpoint_probes (server_id, endpoint_url, probed_at, error_class, probe_run_id, observation_kind)
      VALUES ($1, 'https://h0.invalid/mcp', now(), 'ok', $2, 'REACHABILITY') ON CONFLICT (probe_run_id, server_id, endpoint_url, observation_kind) WHERE probe_run_id IS NOT NULL DO NOTHING`, [serverId(0), r1]);
    assert.equal(dup.rowCount, 0);

    // A3: already COMPLETE -> no work.
    const again = deps(pool, clock, okRow(clock));
    assert.equal((await probeMcpEndpointsDaily(again, provenance)).outcome, 'ALREADY_COMPLETE');
    assert.equal(again.probes.length, 0);

    // A3: overlapping invocations. B starts while A holds a live lease -> B does no work.
    await reset(); await seed(pool, 600);
    const c3 = new Clock(Date.parse('2026-11-10T08:00:00Z'));
    let releaseA!: () => void; const gate = new Promise<void>((r) => { releaseA = r; });
    let started = 0;
    const a = deps(pool, c3, async (sid, url) => { if (++started === 1) await gate; return okRow(c3)(sid, url); });
    const aRun = probeMcpEndpointsDaily(a, provenance);
    await new Promise((r) => setTimeout(r, 300)); // A has claimed and is blocked on its first probe
    const b = deps(pool, c3, okRow(c3));
    const recB = await probeMcpEndpointsDaily(b, provenance);
    assert.equal(recB.outcome, 'OWNED_ELSEWHERE');
    assert.equal(b.probes.length, 0, 'the overlapping invocation sends no request');
    releaseA();
    assert.equal((await aRun).outcome, 'COMPLETE');
    passed.push('A3 overlapping invocations: second invocation sends 0 requests while a live lease exists');

    // A3b: stale owner takeover. A frozen owner's lease expires; B takes over; A stops at its next heartbeat.
    await reset(); await seed(pool, 1_100);
    const c4 = new Clock(Date.parse('2026-11-10T09:00:00Z'));
    let frozen!: () => void; const freeze = new Promise<void>((r) => { frozen = r; });
    let aProbes = 0;
    const a2 = deps(pool, c4, async (sid, url) => { aProbes++; if (aProbes >= 520) await freeze; return okRow(c4)(sid, url); });
    const a2Run = probeMcpEndpointsDaily(a2, provenance);
    while ((await pool.query(`SELECT 1 FROM mcp_endpoint_probes`)).rowCount! < 500) await new Promise((r) => setTimeout(r, 50));
    c4.advance(LEASE_STALE_MS + 60_000); // A's last heartbeat is now stale
    const b2 = deps(pool, c4, okRow(c4));
    const recB2 = await probeMcpEndpointsDaily(b2, provenance);
    assert.equal(recB2.outcome, 'COMPLETE');
    assert.ok((await pool.query(`SELECT 1 FROM scan_runs WHERE status LIKE 'batch abandoned%'`)).rowCount === 1, 'the stale owner is recorded as abandoned');
    frozen();
    const recA2 = await a2Run;
    assert.equal(recA2.outcome, 'CONTINUE', 'the superseded owner does not record COMPLETE');
    const r4 = recB2.probeRunId!;
    const s4 = await storedFor(pool, r4);
    assert.deepEqual(s4, { rows: 1_100, distinct: 1_100 }, 'takeover never stores a row twice');
    assert.equal((await runState(pool, r4)).state, 'COMPLETE');
    const overlapRequests = aProbes + b2.probes.length - 1_100;
    assert.ok(overlapRequests <= MAX_DUPLICATE_REQUESTS_PER_TAKEOVER, `duplicate requests ${overlapRequests} within the proven bound ${MAX_DUPLICATE_REQUESTS_PER_TAKEOVER}`);
    assert.ok(aProbes <= 520 + 7, 'the superseded owner sent nothing new after waking: it re-checked its lease before any further dispatch');
    passed.push(`A3b stale-lease takeover: abandoned row recorded, 0 duplicate rows, ${overlapRequests} duplicate external request(s) from in-flight work (bounded, not exactly-once)`);

    // A4: deadline drains in-flight work and leaves resumable state; continuation requested.
    await reset(); await seed(pool, 400);
    const c5 = new Clock(Date.parse('2026-11-10T10:00:00Z'));
    const slow = deps(pool, c5, (sid, url) => { c5.advance(60_000); return okRow(c5)(sid, url); });
    const rec5 = await probeMcpEndpointsDaily(slow, provenance);
    assert.equal(rec5.outcome, 'CONTINUE'); assert.equal(rec5.deadlineHit, true); assert.equal(rec5.continuationRequested, true);
    const st5 = await runState(pool, rec5.probeRunId!);
    assert.equal(st5.state, 'RUNNING');
    assert.equal(st5.p, slow.probes.length, 'every dispatched probe was drained and stored');
    assert.equal(rec5.remainingAfter, 400 - slow.probes.length);
    passed.push(`A4 deadline exit: ${slow.probes.length} dispatched, all drained and stored, run RUNNING, continuation requested`);

    // A5 + A6: continuation never arrives; the next UTC day's first invocation closes the old run PARTIAL (visible).
    c5.ms = Date.parse('2026-11-11T00:20:00Z');
    const next = deps(pool, c5, okRow(c5));
    const recN = await probeMcpEndpointsDaily(next, provenance);
    const old = await runState(pool, rec5.probeRunId!);
    assert.deepEqual([old.state, old.failure_code], ['PARTIAL', 'DAY_ENDED_INCOMPLETE']);
    assert.notEqual(recN.probeRunId, rec5.probeRunId, 'the late continuation works the new UTC day');
    assert.equal(recN.outcome, 'COMPLETE');
    passed.push('A5 continuation failure stays visible: day run closed PARTIAL/DAY_ENDED_INCOMPLETE by the next day', 'A6 midnight rollover / late continuation: the next day gets its own run');

    // A6b: an owner that starts before midnight keeps writing to ITS day run after midnight.
    await reset(); await seed(pool, 30);
    const c6 = new Clock(Date.parse('2026-11-10T23:59:30Z'));
    const cross = deps(pool, c6, (sid, url) => { c6.advance(5_000); return okRow(c6)(sid, url); });
    const rec6 = await probeMcpEndpointsDaily(cross, provenance);
    const sched = (await pool.query(`SELECT scheduled_for::text s, (SELECT max(probed_at) FROM mcp_endpoint_probes)::text m FROM mcp_probe_runs WHERE id=$1`, [rec6.probeRunId])).rows[0];
    assert.equal(rec6.outcome, 'COMPLETE');
    assert.ok(sched.s.startsWith('2026-11-10') && sched.m.startsWith('2026-11-11'), 'run keyed to its start day, observations keep true times');

    // A7: COMPLETE impossible while eligible work remains — eligibility grows between invocations; persistence failure.
    await reset(); await seed(pool, 600);
    const c7 = new Clock(Date.parse('2026-11-10T11:00:00Z'));
    const failing = deps(pool, c7, okRow(c7), { insertFailAt: 1 });
    const rec7 = await probeMcpEndpointsDaily(failing, provenance);
    assert.equal(rec7.outcome, 'CONTINUE'); assert.equal(exitCodeFor(rec7.outcome, rec7.errors), 1, 'a database failure is red even though the run is recoverable');
    const st7 = await runState(pool, rec7.probeRunId!);
    assert.equal(st7.state, 'RUNNING'); assert.equal(st7.f, DAILY_INSERT_CHUNK, 'lost rows (one failed chunk) are counted, not hidden');
    await seed(pool, 25, 600); // registry added servers mid-day
    await pool.query(`UPDATE mcp_servers SET status='deleted' WHERE id = $1`, [serverId(599)]); // and deleted one already stored
    const fix = deps(pool, c7, okRow(c7));
    const rec7b = await probeMcpEndpointsDaily(fix, provenance);
    assert.equal(rec7b.outcome, 'COMPLETE');
    const st7b = await runState(pool, rec7.probeRunId!);
    assert.deepEqual([st7b.e, st7b.p, st7b.f], [625, 625, 0], 'universe = eligible now (624) + stored-then-deleted (1)');
    passed.push('A7 COMPLETE only when nothing eligible remains (DB failure -> RUNNING + counted losses; added/removed endpoints reconciled)');

    // A8: invocation ceiling -> PARTIAL with MAX_INVOCATIONS_REACHED, exit 1.
    await reset(); await seed(pool, 300);
    process.env.PROBE_MAX_INVOCATIONS_PER_DAY = '2';
    const c8 = new Clock(Date.parse('2026-11-10T12:00:00Z'));
    for (let i = 0; i < 2; i++) {
      const start = c8.ms;
      const slow8 = deps(pool, c8, (sid, url) => { c8.advance(60_000); return okRow(c8)(sid, url); });
      const r = await probeMcpEndpointsDaily(slow8, provenance);
      assert.equal(r.outcome, 'CONTINUE');
      assert.equal(r.continuationRequested, i === 0, 'no continuation is requested past the ceiling');
      c8.ms = start + 100 * 60_000;
    }
    const rec8 = await probeMcpEndpointsDaily(deps(pool, c8, okRow(c8)), provenance);
    assert.equal(rec8.outcome, 'MAX_INVOCATIONS'); assert.equal(exitCodeFor(rec8.outcome, 0), 1);
    assert.deepEqual(Object.values(await runState(pool, rec8.probeRunId!)).slice(0, 2), ['PARTIAL', 'MAX_INVOCATIONS_REACHED']);
    delete process.env.PROBE_MAX_INVOCATIONS_PER_DAY;
    passed.push('A8 invocation ceiling reached -> PARTIAL/MAX_INVOCATIONS_REACHED, red');

    // A9: process killed AFTER persistence without closing its batch (no catch ran): the next claim abandons it.
    await reset(); await seed(pool, 50);
    const c9 = new Clock(Date.parse('2026-11-10T13:00:00Z'));
    const first = await probeMcpEndpointsDaily(deps(pool, c9, okRow(c9)), provenance);
    await pool.query(`UPDATE mcp_probe_runs SET state='RUNNING', completed_at=NULL WHERE id=$1`, [first.probeRunId]);
    await pool.query(`INSERT INTO scan_runs (started_at, status) VALUES (now(), $1)`, [batchStatus('running', first.probeRunId!, 9, new Date(c9.ms).toISOString())]);
    c9.advance(LEASE_STALE_MS + 1);
    const after9 = deps(pool, c9, okRow(c9));
    const rec9 = await probeMcpEndpointsDaily(after9, provenance);
    assert.equal(after9.probes.length, 0, 'everything persisted before the kill is not requested again');
    assert.equal(rec9.outcome, 'COMPLETE');
    passed.push('A9 kill after persistence: dead batch abandoned visibly, 0 re-requests');

    // A10: SELF-FENCING. The owner can reach the network but NOT the database: heartbeats and inserts fail. It must
    // stop dispatching before its lease could be taken over (LEASE_STALE_MS), so a successor never overlaps it.
    await reset(); await seed(pool, 400);
    const c10 = new Clock(Date.parse('2026-11-10T14:00:00Z'));
    const cut = deps(pool, c10, (sid, url) => { c10.advance(30_000); return okRow(c10)(sid, url); });
    const realQuery = cut.query; let dbDown = false;
    cut.query = (async (text: string, params?: unknown[]) => {
      if (dbDown && text.trim().startsWith("UPDATE scan_runs SET status = $2")) throw new Error('fixture: network partition to the database');
      return realQuery(text as never, params as never);
    }) as DailyDependencies['query'];
    const realInsert = cut.insert;
    cut.insert = async (...a) => { if (dbDown) throw new Error('fixture: network partition to the database'); return realInsert(...a); };
    cut.probe = (async (sid: string, url: string) => { if (cut.probes.length === 3) dbDown = true; cut.probes.push(url); c10.advance(30_000); return okRow(c10)(sid, url); }) as DailyDependencies['probe'];
    const rec10 = await probeMcpEndpointsDaily(cut, provenance).catch((e) => ({ outcome: 'THREW', detail: String(e) } as never));
    const fencedAfter = cut.probes.length;
    // At 30 s per probe the fence (13 min without a confirmed heartbeat) allows at most ~27 probes, far fewer than 400.
    assert.ok(fencedAfter <= Math.ceil(SELF_FENCE_MS / 30_000) + 8, `self-fenced after ${fencedAfter} requests`);
    assert.ok(fencedAfter < 400);
    assert.ok(SELF_FENCE_MS < LEASE_STALE_MS, 'the owner fences itself before anyone may take over');
    passed.push(`A10 self-fencing: database unreachable -> dispatch stopped after ${fencedAfter} request(s), ${Math.round(SELF_FENCE_MS / 60_000)} min < ${LEASE_STALE_MS / 60_000} min lease (outcome ${(rec10 as { outcome: string }).outcome})`);
  } finally {
    await pool.end();
  }
  return passed;
}

async function main(): Promise<void> {
  pureRules();
  const url = process.env.MCP_PHASE1_DISPOSABLE_PG_URL;
  if (!url) {
    console.log('  disposable database scenarios: SKIPPED (set MCP_PHASE1_DISPOSABLE_PG_URL to a loopback Postgres)');
  } else {
    for (const p of await databaseScenarios(url)) console.log(`  PASS ${p}`);
  }
  console.log('MCP probe day-run contract: passed');
}

main().catch((error) => { console.error(error); process.exitCode = 1; });
