/**
 * lib/mcp/probeDayRun.ts — pure rules for the RESUMABLE DAILY reachability run (MCP Phase 1A, 2026-11-19).
 *
 * WHY. The single-invocation probe sweep ran 95-117 min against the job's 120-min timeout on 2026-11-15..18
 * and grows with the corpus (~650 servers/day). A kill at 120 min loses the run's closing record. The daily
 * run model keeps ONE logical mcp_probe_runs row per UTC day and lets several bounded invocations (each with
 * a deadline under the hosting timeout) add to it until every eligible endpoint has a persisted row.
 *
 * WHAT MAKES IT SAFE, AND WHAT IT DOES NOT CLAIM.
 *   - Stored rows cannot duplicate: mcp_endpoint_probes_run_endpoint_kind_unique (probe_run_id, server_id,
 *     endpoint_url, observation_kind) plus ON CONFLICT DO NOTHING. Remaining work is "eligible minus already
 *     stored for this run", a set difference against that index, not a cursor that can drift.
 *   - Two invocations cannot work the same day concurrently while both are healthy: a claim runs under a
 *     transaction-scoped advisory lock (safe under Supavisor transaction OR session pooling) and refuses when
 *     another invocation holds a live heartbeat on its scan_runs row.
 *   - NOT exactly-once on the network. If an invocation dies after probing but before its rows are flushed,
 *     those endpoints are still "remaining" and the next invocation requests them again. Bounded by one flush
 *     chunk per worker death; never stored twice.
 *   - A stale owner (no heartbeat for LEASE_STALE_MS) is presumed dead. If it was merely frozen and wakes up,
 *     its next heartbeat finds its row taken over and it stops dispatching; at most the requests already in
 *     flight overlap. That residual is documented, not hidden.
 *
 * Everything here is pure: no I/O, no clock reads. The worker (workers/probe-mcp-endpoints.ts) does the I/O.
 */

export const DAY_RUN_POLICY = 'mcp-reachability-day-run-v1';

/** Default deadlines (minutes from the worker's start) under the job's timeout-minutes: 120. */
export const DAILY_DEADLINE_MINUTES_DEFAULT = 95;
/** Single-invocation (legacy) mode: as late as is safe. Drain worst case ~1 min (3 hops x 2 fetches x 10 s), plus
 *  flush, close and ~1 min of job setup before the worker starts. */
export const LEGACY_DEADLINE_MINUTES_DEFAULT = 112;
/** An owner that has not written a heartbeat for this long is presumed dead. Heartbeats are written every
 *  HEARTBEAT_MS and after every flushed chunk, so a live owner is never close to this. */
export const LEASE_STALE_MS = 15 * 60_000;
export const HEARTBEAT_MS = 60_000;
/** SELF-FENCING (2026-11-19). An owner that has not CONFIRMED its lease for this long stops dispatching on its own,
 *  BEFORE anyone may take the lease over (LEASE_STALE_MS). Covers the case a heartbeat cannot: the owner can still
 *  reach the network but not the database (its writes fail, so a successor will re-probe everything it sent). */
export const SELF_FENCE_MS = LEASE_STALE_MS - 2 * HEARTBEAT_MS;
/** Daily mode flushes at most this many probed rows, and never holds a row unflushed longer than
 *  DAILY_MAX_PENDING_MS. A successor re-requests only endpoints whose rows were never stored, so these two bound
 *  duplicate external requests per takeover: (DAILY_INSERT_CHUNK - 1) unflushed + CONCURRENCY in flight = 107. */
export const DAILY_INSERT_CHUNK = 100;
export const DAILY_MAX_PENDING_MS = 30_000;
/** Upper bound on duplicate external requests caused by one takeover (see DAILY_INSERT_CHUNK). */
export const MAX_DUPLICATE_REQUESTS_PER_TAKEOVER = (DAILY_INSERT_CHUNK - 1) + 8;
/** Hard ceiling on invocations per UTC day; PROBE_MAX_INVOCATIONS_PER_DAY may lower it, never raise it. */
export const MAX_INVOCATIONS_CEILING = 12;
export const MAX_INVOCATIONS_DEFAULT = 6;
/** Measured single-worker throughput, concurrency 8: 46,245 endpoints in ~105.9 min on 2026-11-18 = 7.3/s. */
export const MEASURED_ENDPOINTS_PER_SECOND = 7.3;

export type BatchState = 'running' | 'done' | 'error' | 'abandoned' | 'superseded';

/** scan_runs.status for one invocation of a daily run. Never starts with "ok probed=" (that prefix is how the
 *  pre-2026-11-19 reachability panel recognises a complete single-invocation sweep). */
export function batchStatus(state: BatchState, runId: string, invocation: number, heartbeatIso: string, extra = ''): string {
  return `batch ${state} run=${runId} inv=${invocation} hb=${heartbeatIso}${extra ? ` ${extra}` : ''}`.slice(0, 1000);
}

export interface ParsedBatchStatus { state: BatchState; runId: string; invocation: number; heartbeatMs: number }

export function parseBatchStatus(status: string | null | undefined): ParsedBatchStatus | null {
  if (!status) return null;
  const m = /^batch (running|done|error|abandoned|superseded) run=([0-9a-f-]{36}) inv=(\d+) hb=(\S+)/.exec(status);
  if (!m) return null;
  const hb = Date.parse(m[4]);
  if (!Number.isFinite(hb)) return null;
  return { state: m[1] as BatchState, runId: m[2], invocation: Number(m[3]), heartbeatMs: hb };
}

/** True when an open batch row belongs to a live owner. */
export function isLiveOwner(row: { status: string | null; finished_at: string | null }, nowMs: number, staleMs = LEASE_STALE_MS): boolean {
  if (row.finished_at !== null) return false;
  const p = parseBatchStatus(row.status);
  return p !== null && p.state === 'running' && nowMs - p.heartbeatMs < staleMs;
}

export function utcDayStart(ms: number): string {
  const d = new Date(ms);
  return new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate())).toISOString();
}

export type ClaimDecision =
  | { kind: 'OWNED_ELSEWHERE'; ownerRunId: string; ownerInvocation: number }
  | { kind: 'ALREADY_COMPLETE'; runId: string }
  | { kind: 'DAY_CLOSED'; runId: string; state: string }
  | { kind: 'MAX_INVOCATIONS'; runId: string; invocations: number }
  | { kind: 'ADOPT'; runId: string; invocation: number }
  | { kind: 'OPEN'; invocation: 1 };

export interface ClaimInputs {
  /** Open batch rows (finished_at null) of ANY daily run. */
  openBatches: { id: string; status: string | null; finished_at: string | null }[];
  /** Newest daily run row for today's UTC day, if any. */
  today: { id: string; state: string } | null;
  /** Invocations already recorded for today's run (batch rows of any state). */
  invocationsSoFar: number;
  maxInvocations: number;
  nowMs: number;
}

/** The claim rule. Pure; the worker evaluates it inside the advisory-locked claim transaction. */
export function decideClaim(i: ClaimInputs): ClaimDecision {
  const live = i.openBatches.map((b) => ({ b, p: parseBatchStatus(b.status) })).find(({ b }) => isLiveOwner(b, i.nowMs));
  if (live?.p) return { kind: 'OWNED_ELSEWHERE', ownerRunId: live.p.runId, ownerInvocation: live.p.invocation };
  if (!i.today) return { kind: 'OPEN', invocation: 1 };
  if (i.today.state === 'COMPLETE') return { kind: 'ALREADY_COMPLETE', runId: i.today.id };
  if (i.today.state !== 'RUNNING') return { kind: 'DAY_CLOSED', runId: i.today.id, state: i.today.state };
  if (i.invocationsSoFar >= i.maxInvocations) return { kind: 'MAX_INVOCATIONS', runId: i.today.id, invocations: i.invocationsSoFar };
  return { kind: 'ADOPT', runId: i.today.id, invocation: i.invocationsSoFar + 1 };
}

export interface Endpoint { serverId: string; url: string }
export const endpointKey = (e: Endpoint): string => `${e.serverId}\u0000${e.url}`;

/**
 * Remaining work and the run's universe. `done` = endpoints already stored for this run. The universe is
 * eligible-now UNION done: an endpoint probed earlier today stays part of today's run even if its server was
 * deleted or its remote removed since (its row is real evidence); an endpoint added since joins the remaining
 * set. Order of `eligibleNow` is preserved (the worker keeps the legacy ORDER BY name).
 */
export function planRemaining(eligibleNow: readonly Endpoint[], done: ReadonlySet<string>): {
  remaining: Endpoint[]; universe: number; removedSinceStored: number; addedOrPending: number;
} {
  const nowKeys = new Set<string>();
  const remaining: Endpoint[] = [];
  for (const e of eligibleNow) {
    const k = endpointKey(e);
    if (nowKeys.has(k)) continue;
    nowKeys.add(k);
    if (!done.has(k)) remaining.push(e);
  }
  let removedSinceStored = 0;
  for (const k of done) if (!nowKeys.has(k)) removedSinceStored++;
  return { remaining, universe: nowKeys.size + removedSinceStored, removedSinceStored, addedOrPending: remaining.length };
}

export interface DayRunCounts {
  expected: number; eligible: number; attempted: number; completed: number;
  persisted: number; notAttempted: number; failedInternal: number; excluded: number;
}

/**
 * Run-row counts from DB truth (rows stored for the run) plus this invocation's unpersisted losses. Earlier
 * invocations' losses are NOT carried: those endpoints are back in the remaining set and are re-tried, so
 * carrying them would count one endpoint twice and break completed <= eligible. Satisfies every clause of
 * mcp_probe_runs_count_reconciliation_check by construction (asserted by the verifier).
 */
export function dayRunCounts(a: {
  universe: number; storedRows: number; storedAttempted: number; lostThisInvocation: number;
  lostAttempted: number;
}): DayRunCounts {
  const completed = a.storedRows + a.lostThisInvocation;
  const attempted = a.storedAttempted + a.lostAttempted;
  const eligible = Math.max(a.universe, completed);
  return {
    expected: eligible, eligible, excluded: 0,
    completed, persisted: a.storedRows, failedInternal: a.lostThisInvocation,
    attempted, notAttempted: completed - attempted,
  };
}

export type InvocationOutcome =
  | 'COMPLETE' | 'CONTINUE' | 'ALREADY_COMPLETE' | 'OWNED_ELSEWHERE' | 'MAX_INVOCATIONS' | 'DAY_CLOSED' | 'ERROR';

/** State to record after an invocation's work. COMPLETE only when nothing eligible remains and nothing was lost. */
export function finishState(remainingAfter: number, lostThisInvocation: number): 'COMPLETE' | 'RUNNING' {
  return remainingAfter === 0 && lostThisInvocation === 0 ? 'COMPLETE' : 'RUNNING';
}

/** Exit code for an invocation outcome. Legitimate no-work outcomes are 0; anything that needs a human is 1. */
export function exitCodeFor(outcome: InvocationOutcome, persistenceErrors: number): number {
  if (persistenceErrors > 0) return 1;
  return outcome === 'COMPLETE' || outcome === 'CONTINUE' || outcome === 'ALREADY_COMPLETE' || outcome === 'OWNED_ELSEWHERE' ? 0 : 1;
}

/** Invocations needed for `endpoints` at the measured rate with the given deadline (ESTIMATE helper). */
export function invocationsNeeded(endpoints: number, deadlineMinutes: number, rate = MEASURED_ENDPOINTS_PER_SECOND): number {
  return Math.ceil(endpoints / (rate * deadlineMinutes * 60));
}

/** Configured max per day, clamped to [1, MAX_INVOCATIONS_CEILING]. Unreadable values fall back to the default. */
export function maxInvocationsFrom(raw: string | undefined): number {
  if (raw === undefined || raw.trim() === '') return MAX_INVOCATIONS_DEFAULT;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < 1) return MAX_INVOCATIONS_DEFAULT;
  return Math.min(n, MAX_INVOCATIONS_CEILING);
}
