/**
 * probe-mcp-endpoints.ts — reachability probes for MCP remote endpoints.
 *
 * Reads every non-deleted mcp_servers row with at least one remote endpoint
 * and probes each endpoint URL. One mcp_endpoint_probes row per probe.
 * REACHABILITY ONLY, by design:
 *   - HEAD first, GET only when HEAD returns 405
 *   - no credentials of any kind are sent (no Authorization, no cookies,
 *     nothing beyond User-Agent/Accept)
 *   - no MCP protocol negotiation is attempted (no POST, no initialize,
 *     no server/discover)
 *   - at most 2 redirects followed; the final target is recorded
 *
 * Protocol evidence (2026-08-09): each row also records probe_method (what
 * was actually sent: HEAD, or GET after a 405 — never POST), content_type of
 * the terminal response, and response_headers holding ONLY the five-header
 * allowlist in HEADER_ALLOWLIST below. Passive capture from responses the
 * probe already receives — the request surface is unchanged.
 *
 * Identification: requests carry a User-Agent naming AIVE with a contact URL
 * (see USER_AGENT below). Concurrency is capped at 8 with a minimum 100ms
 * gap between requests to the same host; a 429 is recorded as
 * error_class='rate_limited' and backs the host off — never retried hard.
 *
 * error_class is RECORDED at probe time, never inferred later:
 *   dns_failure | connection_refused | timeout | tls_error | rate_limited |
 *   http_error | ok | template_placeholder | other
 * Anything unmatched records 'other' with the raw error string truncated to
 * 200 chars in note — no error is silently swallowed. URLs containing an
 * unsubstituted template placeholder ({host} etc.) record
 * error_class='template_placeholder' WITHOUT a network call. Ephemeral
 * tunnel hosts (trycloudflare.com and similar) are probed normally but
 * flagged in note.
 *
 * Env: AIVE_INGEST_DATABASE_URL (scoped aive_ingest role). Optional:
 * PROBE_FRESHNESS_HOURS (tripwire window, default 48), PROBE_LIMIT
 * (cap endpoint count for smoke tests; unset = full corpus).
 */

import { writeFileSync, appendFileSync } from 'node:fs';
import { q, insertRows, endIngestPool, connectWithRetry } from '../lib/ingest/db';
import { parseLimit } from '../lib/ingest/parseLimit';
import { assertOutboundAllowed, SsrfBlockedError } from '../lib/net/ssrfGuard';
import { runWorkerMain } from '../lib/ingest/hollowGuard';
import {
  DAILY_DEADLINE_MINUTES_DEFAULT, LEGACY_DEADLINE_MINUTES_DEFAULT, HEARTBEAT_MS, SELF_FENCE_MS,
  DAILY_INSERT_CHUNK, DAILY_MAX_PENDING_MS,
  batchStatus, parseBatchStatus, isLiveOwner, utcDayStart, decideClaim, endpointKey, planRemaining,
  dayRunCounts, finishState, exitCodeFor, invocationsNeeded, maxInvocationsFrom, type InvocationOutcome,
} from '../lib/mcp/probeDayRun';

const USER_AGENT =
  'AIVE-MCP-EndpointProbe/1.0 (+https://github.com/eXaive/aive-ingest; reachability check only, no auth attempted)';

const CONCURRENCY = 8;          // hard cap — spec'd, do not raise
const MIN_HOST_GAP_MS = 100;    // minimum spacing between requests to one host
const RATE_LIMIT_BACKOFF_MS = 5_000; // extra host spacing after a 429
const TIMEOUT_MS = 10_000;
const MAX_REDIRECTS = 2;
const INSERT_CHUNK = 500;
/** Waits before re-sending a chunk refused with too_many_connections (SQLSTATE
 *  53300). aive_ingest has CONNECTION LIMIT 4 shared by every worker, and
 *  delayed GitHub schedules let otherwise-disjoint MCP workflows overlap
 *  (2026-10-06: the listing collector started 14:47Z inside this sweep; one
 *  500-row chunk was lost at 14:50Z). The refusal happens at connect, before
 *  any row is written, and the insert is ON CONFLICT DO NOTHING, so a re-send
 *  cannot duplicate. ~3 min total, then the chunk fails as before (PARTIAL). */
export const CONNECTION_LIMIT_RETRY_MS: readonly number[] = [5_000, 15_000, 45_000, 120_000];
const isConnectionLimit = (err: unknown): boolean =>
  (err as { code?: unknown } | null)?.code === '53300';
export const PROBE_VANTAGE_ID = 'github-actions-default';
export const COLLECTOR_ENVIRONMENT = 'github_actions';
export const PROBE_POLICY_VERSION = 'mcp-reachability-v1';
export const ERROR_TAXONOMY_VERSION = 'mcp-reachability-errors-v1';

// Ephemeral tunnel hosts: probed normally, flagged in note (a tunnel that is
// up today proves nothing about tomorrow — the flag lets readers segment).
const TUNNEL_HOST_SUFFIXES = [
  'trycloudflare.com', 'ngrok.io', 'ngrok-free.app', 'ngrok.app', 'ngrok.dev',
  'loca.lt', 'serveo.net', 'localhost.run',
];

type ErrorClass =
  | 'dns_failure' | 'connection_refused' | 'timeout' | 'tls_error'
  | 'rate_limited' | 'http_error' | 'ok' | 'template_placeholder' | 'other';

// response_headers allowlist — ONLY these five are ever stored, lowercase.
//   server / www-authenticate : infra + auth-scheme identification
//   x-accel-buffering         : SSE-behind-proxy signal
//   mcp-protocol-version      : infra identification and corroboration only —
//                               NOT era evidence. Revision 2026-07-28 REQUIRES
//                               this header on every POST, so its presence
//                               dates a server not at all (migration
//                               20260809000017, which retracted the earlier
//                               claim in …0013 that it did).
//   mcp-session-id            : ONE-WAY era evidence. Sessions were removed in
//                               2026-07-28 and a conformant server must ignore
//                               the header and never mint or echo one, so a
//                               response carrying it is running an older
//                               revision. Presence proves that; ABSENCE PROVES
//                               NOTHING.
// Arbitrary headers are NEVER stored: bounded row size, no accidental
// capture of anything reflective or sensitive. Values truncated to 256.
const HEADER_ALLOWLIST = [
  'server', 'www-authenticate', 'x-accel-buffering',
  'mcp-protocol-version', 'mcp-session-id',
] as const;
const HEADER_VALUE_MAX = 256;

function pickAllowlistedHeaders(h: Headers): Record<string, string> | null {
  const out: Record<string, string> = {};
  for (const name of HEADER_ALLOWLIST) {
    const v = h.get(name);
    if (v !== null) out[name] = v.slice(0, HEADER_VALUE_MAX);
  }
  return Object.keys(out).length > 0 ? out : null;
}

export interface ProbeRow {
  server_id: string;
  endpoint_url: string;
  probed_at: string;
  http_status: number | null;
  response_time_ms: number | null;
  error_class: ErrorClass;
  tls_valid: boolean | null;
  redirect_target: string | null;
  note: string | null;
  // Protocol evidence. probe_method is the method of the attempt this row
  // records ('HEAD' | 'GET', even when that attempt threw); null = no
  // request was made (template placeholder / invalid URL / non-http scheme).
  probe_method: 'HEAD' | 'GET' | null;
  content_type: string | null;
  response_headers: Record<string, string> | null;
}

// ── per-host pacing gate ─────────────────────────────────────────────────────
// Reserves the next allowed slot for a host atomically (single event loop),
// so 8 concurrent workers never violate the per-host minimum gap.
const hostGate = new Map<string, number>();
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function paceHost(host: string, extraMs = 0): Promise<void> {
  const now = Date.now();
  const next = hostGate.get(host) ?? 0;
  const start = Math.max(now, next);
  hostGate.set(host, start + MIN_HOST_GAP_MS + extraMs);
  if (start > now) await sleep(start - now);
}

function backoffHost(host: string, ms: number): void {
  hostGate.set(host, Math.max(hostGate.get(host) ?? 0, Date.now() + ms));
}

// ── error classification ─────────────────────────────────────────────────────
const TLS_CODE_HINTS = [
  'ERR_TLS', 'ERR_SSL', 'UNABLE_TO_VERIFY', 'CERT_', 'DEPTH_ZERO_SELF_SIGNED',
  'SELF_SIGNED_CERT', 'HOSTNAME_MISMATCH', 'ERR_OSSL',
];

function classifyException(err: unknown): { cls: ErrorClass; tls: boolean | null; raw: string } {
  const e = err as { name?: string; code?: string; message?: string; cause?: { code?: string; message?: string } };
  const code = e?.cause?.code ?? e?.code ?? '';
  const raw = `${code} ${e?.cause?.message ?? e?.message ?? String(err)}`.trim();
  if (e?.name === 'TimeoutError' || e?.name === 'AbortError' || code === 'ETIMEDOUT' || code === 'UND_ERR_CONNECT_TIMEOUT' || code === 'UND_ERR_HEADERS_TIMEOUT') {
    return { cls: 'timeout', tls: null, raw };
  }
  if (code === 'ENOTFOUND' || code === 'EAI_AGAIN') return { cls: 'dns_failure', tls: null, raw };
  if (code === 'ECONNREFUSED') return { cls: 'connection_refused', tls: null, raw };
  if (TLS_CODE_HINTS.some((h) => code.includes(h)) || /certificate|tls|ssl/i.test(raw)) {
    return { cls: 'tls_error', tls: false, raw };
  }
  return { cls: 'other', tls: null, raw };
}

// ── single-endpoint probe ────────────────────────────────────────────────────
async function fetchOnce(url: string, method: 'HEAD' | 'GET') {
  const res = await fetch(url, {
    method,
    redirect: 'manual',
    signal: AbortSignal.timeout(TIMEOUT_MS),
    headers: { 'User-Agent': USER_AGENT, Accept: '*/*' },
  });
  // Drain nothing: we only need status + headers. Cancel any body.
  try { await res.body?.cancel(); } catch { /* already consumed/none */ }
  return res;
}

export async function probeEndpoint(serverId: string, url: string): Promise<ProbeRow> {
  const probedAt = new Date().toISOString();
  const base: ProbeRow = {
    server_id: serverId, endpoint_url: url, probed_at: probedAt,
    http_status: null, response_time_ms: null, error_class: 'other',
    tls_valid: null, redirect_target: null, note: null,
    probe_method: null, content_type: null, response_headers: null,
  };

  // Template placeholders: recorded, never fetched.
  if (/\{[^}]*\}/.test(url)) {
    return { ...base, error_class: 'template_placeholder', note: 'unsubstituted template placeholder — no network call made' };
  }

  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    return { ...base, error_class: 'other', note: `invalid URL: ${url.slice(0, 160)}` };
  }
  if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') {
    return { ...base, error_class: 'other', note: `non-http(s) scheme ${parsed.protocol} — not probed` };
  }

  const tunnel = TUNNEL_HOST_SUFFIXES.find((s) => parsed.hostname === s || parsed.hostname.endsWith('.' + s));
  const notes: string[] = tunnel ? [`ephemeral tunnel host (${tunnel})`] : [];
  const isHttps = parsed.protocol === 'https:';

  let current = parsed;
  let redirects = 0;
  let redirectTarget: string | null = null;
  // Method of the most recent attempt — recorded even when the attempt
  // throws (probe_method is evidence of what we SENT, not what answered).
  let method: 'HEAD' | 'GET' = 'HEAD';

  // Passive evidence from a response the probe already holds. Terminal
  // responses only — callers below invoke this exactly where they record
  // http_status, so evidence always describes the same response as the row.
  const evidence = (res: Response) => ({
    probe_method: method,
    content_type: res.headers.get('content-type')?.slice(0, HEADER_VALUE_MAX) ?? null,
    response_headers: pickAllowlistedHeaders(res.headers),
  });

  while (true) {
    await paceHost(current.hostname);
    const t0 = Date.now();
    let res: Response;
    try {
      // SSRF guard: this hop's address (the original URL or a redirect target) must be contactable.
      await assertOutboundAllowed(current, redirects);
      method = 'HEAD';
      res = await fetchOnce(current.href, 'HEAD');
      // HEAD → GET fallback only on 405 Method Not Allowed.
      if (res.status === 405) {
        await paceHost(current.hostname);
        method = 'GET';
        res = await fetchOnce(current.href, 'GET');
        notes.push('HEAD returned 405; probed with GET');
      }
    } catch (err) {
      if (err instanceof SsrfBlockedError) {
        notes.push(err.message);
        return {
          ...base, error_class: 'other', redirect_target: redirectTarget,
          note: notes.join('; ').slice(0, 400),
          // NULL = no request was sent for the original URL; a refused redirect still records what was sent.
          probe_method: err.hop === 0 ? null : method,
        };
      }
      const { cls, tls, raw } = classifyException(err);
      if (cls === 'other') notes.push(raw.slice(0, 200));
      return {
        ...base, response_time_ms: Date.now() - t0, error_class: cls,
        tls_valid: tls ?? (cls === 'tls_error' ? false : null),
        redirect_target: redirectTarget, note: notes.length ? notes.join('; ').slice(0, 400) : null,
        probe_method: method,
      };
    }
    const elapsed = Date.now() - t0;

    // Redirect: follow at most MAX_REDIRECTS, recording the final target.
    if (res.status >= 300 && res.status < 400 && res.headers.get('location')) {
      const loc = new URL(res.headers.get('location')!, current.href);
      redirectTarget = loc.href;
      if (redirects < MAX_REDIRECTS) {
        redirects++;
        current = loc;
        continue;
      }
      // Redirect budget exhausted: record the last 3xx as the outcome.
      return {
        ...base, http_status: res.status, response_time_ms: elapsed,
        error_class: 'ok', tls_valid: isHttps ? true : null,
        redirect_target: redirectTarget,
        note: [...notes, `redirect budget (${MAX_REDIRECTS}) exhausted — not followed further`].join('; ').slice(0, 400),
        ...evidence(res),
      };
    }

    // Terminal response.
    let cls: ErrorClass;
    if (res.status === 429) {
      cls = 'rate_limited';
      backoffHost(current.hostname, RATE_LIMIT_BACKOFF_MS);
      notes.push(`429 — host backed off ${RATE_LIMIT_BACKOFF_MS}ms, not retried`);
    } else if (res.status >= 400) {
      cls = 'http_error';
    } else {
      cls = 'ok';
    }
    return {
      ...base, http_status: res.status, response_time_ms: elapsed, error_class: cls,
      tls_valid: (isHttps || current.protocol === 'https:') ? true : null,
      redirect_target: redirectTarget,
      note: notes.length ? notes.join('; ').slice(0, 400) : null,
      ...evidence(res),
    };
  }
}

// ── scan_runs bookkeeping (same pattern as the four ingest workers) ─────────
async function openScanRun(startedAt: Date, query: typeof q = q): Promise<string | null> {
  try {
    const rows = await query<{ id: string }>(
      "INSERT INTO scan_runs (started_at, status) VALUES ($1, 'running') RETURNING id",
      [startedAt.toISOString()],
    );
    return rows[0]?.id ?? null;
  } catch (err) {
    console.error('[probe-mcp-endpoints] scan_runs insert failed:', err instanceof Error ? err.message : err);
    return null;
  }
}

async function closeScanRun(id: string | null, fields: { pages_fetched: number | null; servers_returned: number | null; status: string }, query: typeof q = q): Promise<void> {
  if (!id) return;
  try {
    await query(
      'UPDATE scan_runs SET finished_at = now(), pages_fetched = $2, servers_returned = $3, status = $4 WHERE id = $1',
      [id, fields.pages_fetched, fields.servers_returned, fields.status],
    );
  } catch (err) {
    console.error('[probe-mcp-endpoints] scan_runs update failed:', err instanceof Error ? err.message : err);
  }
}

type ProbeRunState = 'RUNNING' | 'COMPLETE' | 'PARTIAL' | 'FAILED' | 'CANCELLED';

export interface ProbeRunProvenance {
  scheduledFor: string | null;
  triggerKind: 'SCHEDULED' | 'MANUAL';
  collectorVersion: string;
  externalWorkflowRunId: string | null;
  externalWorkflowRunAttempt: number | null;
}

export interface ProbeExecutionDependencies {
  query: typeof q;
  insert: typeof insertRows;
  probe: typeof probeEndpoint;
  now: () => Date;
  /** Injected so verification does not really wait out the connection-limit backoff. */
  sleep?: (ms: number) => Promise<void>;
}

const defaultDependencies: ProbeExecutionDependencies = {
  query: q,
  insert: insertRows,
  probe: probeEndpoint,
  now: () => new Date(),
};

function provenanceFromEnvironment(): ProbeRunProvenance {
  const trigger = process.env.AIVE_PROBE_TRIGGER_KIND === 'SCHEDULED' ? 'SCHEDULED' : 'MANUAL';
  const attemptRaw = process.env.AIVE_PROBE_WORKFLOW_RUN_ATTEMPT;
  const attempt = attemptRaw && /^\d+$/.test(attemptRaw) && Number(attemptRaw) > 0 ? Number(attemptRaw) : null;
  const scheduledRaw = process.env.AIVE_PROBE_SCHEDULED_FOR?.trim();
  const scheduledFor = scheduledRaw && Number.isFinite(Date.parse(scheduledRaw)) ? new Date(scheduledRaw).toISOString() : null;
  return {
    scheduledFor,
    triggerKind: trigger,
    collectorVersion: process.env.AIVE_PROBE_COLLECTOR_VERSION?.trim() || 'local-unversioned',
    externalWorkflowRunId: process.env.AIVE_PROBE_WORKFLOW_RUN_ID?.trim() || null,
    externalWorkflowRunAttempt: attempt,
  };
}

async function openProbeRun(
  startedAt: Date,
  provenance: ProbeRunProvenance,
  query: typeof q,
): Promise<string> {
  const rows = await query<{ id: string }>(
    `INSERT INTO mcp_probe_runs (
       started_at, scheduled_for, trigger_kind, state,
       probe_vantage_id, collector_environment, collector_version,
       probe_policy_version, error_taxonomy_version,
       external_workflow_run_id, external_workflow_run_attempt
     ) VALUES ($1,$2,$3,'RUNNING',$4,$5,$6,$7,$8,$9,$10) RETURNING id`,
    [
      startedAt.toISOString(), provenance.scheduledFor, provenance.triggerKind,
      PROBE_VANTAGE_ID, COLLECTOR_ENVIRONMENT, provenance.collectorVersion,
      PROBE_POLICY_VERSION, ERROR_TAXONOMY_VERSION,
      provenance.externalWorkflowRunId, provenance.externalWorkflowRunAttempt,
    ],
  );
  const id = rows[0]?.id;
  if (!id) throw new Error('mcp_probe_runs insert returned no run id; refusing to probe without durable run identity');
  return id;
}

type ProbeRunCounts = {
  expected: number; eligible: number; attempted: number; completed: number;
  persisted: number; notAttempted: number; failedInternal: number; excluded: number;
};

async function updateProbeRun(
  id: string,
  state: ProbeRunState,
  counts: ProbeRunCounts,
  failureCode: string | null,
  query: typeof q,
): Promise<void> {
  await query(
    `UPDATE mcp_probe_runs SET
       completed_at = CASE WHEN $2 = 'RUNNING' THEN NULL ELSE now() END,
       state = $2,
       expected_endpoint_count = $3,
       eligible_endpoint_count = $4,
       attempted_endpoint_count = $5,
       completed_endpoint_count = $6,
       persisted_endpoint_count = $7,
       not_attempted_endpoint_count = $8,
       failed_internal_count = $9,
       excluded_endpoint_count = $10,
       failure_code = $11
     WHERE id = $1`,
    [id, state, counts.expected, counts.eligible, counts.attempted, counts.completed,
      counts.persisted, counts.notAttempted, counts.failedInternal, counts.excluded, failureCode],
  );
}

// ── freshness tripwire (same pattern as the ingest workers) ─────────────────
const FRESHNESS_PARSED = parseLimit(process.env.PROBE_FRESHNESS_HOURS, 48);

export async function assertProbeFreshness(): Promise<void> {
  if (!FRESHNESS_PARSED.ok || FRESHNESS_PARSED.value === null) {
    throw new Error(`PROBE_FRESHNESS_HOURS unreadable: ${FRESHNESS_PARSED.problem}`);
  }
  const rows = await q<{ newest: string | null }>('SELECT max(probed_at)::text AS newest FROM mcp_endpoint_probes');
  const newestMs = rows[0]?.newest ? Date.parse(rows[0].newest) : 0;
  const ageHours = (Date.now() - newestMs) / 3_600_000;
  if (ageHours > FRESHNESS_PARSED.value) {
    throw new Error(
      `mcp_endpoint_probes stale: newest probe ${rows[0]?.newest ?? 'NONE'} is ${ageHours.toFixed(1)}h old (limit ${FRESHNESS_PARSED.value}h)`,
    );
  }
  console.log(`[probe-mcp-endpoints] freshness ok — newest probe ${ageHours.toFixed(1)}h old`);
}

// ── shared: eligible endpoints ───────────────────────────────────────────────
export interface EligibleSelection {
  items: { serverId: string; url: string }[];
  servers: number;
  skippedDeletedServers: number;
  duplicateEndpoints: number;
}

/** Every (server_id, url) pair to probe today, in the long-standing ORDER BY name order. Shared by both modes. */
export async function loadEligibleEndpoints(query: typeof q): Promise<EligibleSelection> {
  // Deleted servers are skipped entirely (their endpoints are expected dead;
  // probing them would pollute the reachability signal). Count reported.
  const skippedRows = await query<{ n: string }>(
    "SELECT count(*) AS n FROM mcp_servers WHERE status = 'deleted' AND remotes IS NOT NULL AND jsonb_array_length(remotes) > 0",
  );
  const skippedDeletedServers = Number(skippedRows[0]?.n ?? 0);

  const servers = await query<{ id: string; remotes: { url?: string }[] }>(
    "SELECT id, remotes FROM mcp_servers WHERE status != 'deleted' AND remotes IS NOT NULL AND jsonb_array_length(remotes) > 0 ORDER BY name",
  );

  const items: { serverId: string; url: string }[] = [];
  /* DE-DUP ON (server_id, url) -- the effective unique key within a run, since
     probe_run_id and observation_kind are constant across it.

     A server may declare ONE url under several transports: 87 of the 88
     collisions on run #36 (2026-09-05) were the same address listed as both
     "sse" and "streamable-http". Transport is neither probed nor stored (it is
     absent from ProbeRow and COLS), so the second probe issues an identical
     request and produces an identical row. Skipping it removes redundant
     network work, not evidence. */
  const seen = new Set<string>();
  let duplicateEndpoints = 0;
  for (const s of servers) {
    for (const r of s.remotes ?? []) {
      if (!r || typeof r.url !== 'string' || r.url.length === 0) continue;
      // NUL separator: cannot occur in a uuid or a url, so no key can collide
      // across a boundary the way a "/" or "|" separator could.
      const key = `${s.id}\u0000${r.url}`;
      if (seen.has(key)) { duplicateEndpoints++; continue; }
      seen.add(key);
      items.push({ serverId: s.id, url: r.url });
    }
  }
  if (duplicateEndpoints > 0) {
    console.log(`[probe-mcp-endpoints] ${duplicateEndpoints} duplicate (server,url) endpoint(s) collapsed — same address declared under multiple transports`);
  }
  return { items, servers: servers.length, skippedDeletedServers, duplicateEndpoints };
}

// ── shared: bounded dispatch + progressive persistence ──────────────────────
const COLS = ['server_id', 'endpoint_url', 'probed_at', 'http_status', 'response_time_ms', 'error_class', 'tls_valid', 'redirect_target', 'note', 'probe_method', 'content_type', 'response_headers', 'probe_run_id', 'observation_kind'];

export interface DispatchResult {
  completed: number; attempted: number; notAttempted: number;
  persisted: number; persistedAttempted: number;
  /** Probed but not stored (failed chunk, or skipped by the run-unique index). */
  lost: number; lostAttempted: number;
  /** Rows a resumed invocation found already stored (ON CONFLICT skip on a key another invocation wrote). */
  alreadyStored: number;
  errors: number; byClass: Record<string, number>;
  deadlineHit: boolean; stopped: boolean; notDispatched: number;
}

/**
 * Probe `items` with CONCURRENCY workers, flushing every INSERT_CHUNK rows. No new item is dispatched once
 * `deadlineAtMs` has passed or `shouldStop()` is true; requests already in flight finish and are flushed
 * (graceful drain). `onFlushed` runs after every flush (the daily mode's heartbeat). Never throws for a failed
 * chunk: it is counted and the run cannot be COMPLETE.
 */
export function newDispatchResult(): DispatchResult {
  return {
    completed: 0, attempted: 0, notAttempted: 0, persisted: 0, persistedAttempted: 0,
    lost: 0, lostAttempted: 0, alreadyStored: 0, errors: 0, byClass: {},
    deadlineHit: false, stopped: false, notDispatched: 0,
  };
}

/** `r` is owned by the caller and updated in place, so a caller that catches an exception mid-sweep still
 *  sees exactly what was completed and persisted up to that point (the pre-refactor accounting). */
async function dispatchProbes(
  items: readonly { serverId: string; url: string }[],
  probeRunId: string,
  dependencies: ProbeExecutionDependencies,
  opts: {
    deadlineAtMs: number; shouldStop?: () => Promise<boolean>; onFlushed?: () => Promise<void>; resumed: boolean;
    /** Rows per flush (default INSERT_CHUNK, the long-standing single-mode value). */
    chunkSize?: number;
    /** Flush when the oldest unflushed row is this old (default: no time limit, single mode). */
    maxPendingMs?: number;
  },
  r: DispatchResult = newDispatchResult(),
): Promise<DispatchResult> {
  let pending: ProbeRow[] = [];
  let oldestPendingMs: number | null = null;
  const chunkSize = opts.chunkSize ?? INSERT_CHUNK;
  const sleep = dependencies.sleep ?? ((ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms)));

  // Results flush to the DB progressively (every INSERT_CHUNK completed
  // probes), same posture as the ingest workers' during-run chunk writes: a
  // process death mid-sweep keeps everything probed so far instead of losing
  // the hour. Insert failures are run errors (red run), never dropped silently.
  const flush = async () => {
    if (pending.length === 0) return;
    const chunk = pending;
    pending = [];
    oldestPendingMs = null;
    const chunkAttempted = chunk.filter((row) => row.probe_method !== null).length;
    const insertChunk = async (): Promise<number> => {
      for (let attempt = 0; ; attempt++) {
        try {
          return await dependencies.insert('mcp_endpoint_probes', COLS, chunk.map((row) => [
            row.server_id, row.endpoint_url, row.probed_at, row.http_status, row.response_time_ms,
            row.error_class, row.tls_valid, row.redirect_target, row.note,
            // jsonb pre-serialized per lib/ingest/db contract (node-pg would
            // otherwise mangle objects into Postgres array/record literals).
            row.probe_method, row.content_type,
            row.response_headers ? JSON.stringify(row.response_headers) : null,
            probeRunId, 'REACHABILITY',
          ]), 'probe_run_id, server_id, endpoint_url, observation_kind', 'probe_run_id IS NOT NULL');
        } catch (err) {
          if (!isConnectionLimit(err) || attempt >= CONNECTION_LIMIT_RETRY_MS.length) throw err;
          const wait = CONNECTION_LIMIT_RETRY_MS[attempt];
          console.warn(`[probe-mcp-endpoints] insert chunk (${chunk.length} rows) refused: role connection limit; retry ${attempt + 1}/${CONNECTION_LIMIT_RETRY_MS.length} in ${wait / 1000}s`);
          await sleep(wait);
        }
      }
    };
    try {
      const inserted = await insertChunk();
      /* Count what LANDED, not what was sent. DO NOTHING makes those differ,
         and persisted feeds the COMPLETE/PARTIAL run state -- crediting a
         skipped row would report a lossy run as complete.

         On run #36 (2026-09-05) 88 duplicate rows aborted 17 whole 500-row
         chunks, discarding 8,300 good rows for 88 bad ones. DO NOTHING caps
         that blast radius at the offending row. */
      r.persisted += inserted;
      if (inserted === chunk.length) r.persistedAttempted += chunkAttempted;
      if (inserted < chunk.length) {
        const skipped = chunk.length - inserted;
        if (opts.resumed) {
          /* A resumed daily invocation can meet a key written by an earlier (presumed-dead) invocation that was
             still in flight when the lease was taken over. The row IS stored, so it is neither lost nor
             re-counted here; the run's counts are rebuilt from stored rows at the end. Logged, never silent. */
          r.alreadyStored += skipped;
          console.warn(`[probe-mcp-endpoints] ${skipped} row(s) were already stored for this run by another invocation (lease overlap); not counted twice`);
        } else {
          /* Deliberate: a collision surviving the dedup above is genuinely
             unexpected, so it counts as failedInternal and the run reports
             PARTIAL rather than COMPLETE. A false COMPLETE on a lossy run is
             exactly what the run-state machinery exists to catch. */
          r.lost += skipped;
          console.error(`[probe-mcp-endpoints] ${skipped} row(s) in a ${chunk.length}-row chunk hit the run-unique index and were skipped`);
        }
        // Which rows landed is unknown from a row count, so attempted-ness of the stored subset is approximated
        // as all-attempted minus the skipped share; the daily mode recomputes from stored rows anyway.
        r.persistedAttempted += Math.max(0, chunkAttempted - skipped);
        if (!opts.resumed) r.lostAttempted += Math.min(skipped, chunkAttempted);
      }
    } catch (err) {
      r.errors++;
      r.lost += chunk.length;
      r.lostAttempted += chunkAttempted;
      console.error(`[probe-mcp-endpoints] insert chunk (${chunk.length} rows) failed:`, err instanceof Error ? err.message : err);
    }
    if (opts.onFlushed) await opts.onFlushed();
  };

  let cursor = 0;
  /* First worker error wins and stops the others COOPERATIVELY: each finishes the await it is in (including an
     in-flight chunk insert) and then exits, so no orphaned worker keeps probing or writing after the caller has
     recorded the run's state. Rows still pending in memory are not flushed on error: they count as losses. */
  let abortError: unknown = null;
  const workerLoop = async () => {
    try {
      await workerBody();
    } catch (err) {
      if (abortError === null) abortError = err;
    }
  };
  const workerBody = async () => {
    while (true) {
      if (abortError !== null) return;
      if (dependencies.now().getTime() >= opts.deadlineAtMs) {
        if (!r.deadlineHit) console.log(`[probe-mcp-endpoints] deadline reached — no new endpoints dispatched; draining in-flight requests`);
        r.deadlineHit = true;
        return;
      }
      if (opts.shouldStop && await opts.shouldStop()) { r.stopped = true; return; }
      const i = cursor++;
      if (i >= items.length) return;
      const row = await dependencies.probe(items[i].serverId, items[i].url);
      r.byClass[row.error_class] = (r.byClass[row.error_class] ?? 0) + 1;
      if (row.probe_method === null) r.notAttempted++;
      else r.attempted++;
      if (pending.length === 0) oldestPendingMs = dependencies.now().getTime();
      pending.push(row);
      r.completed++;
      const tooOld = opts.maxPendingMs !== undefined && oldestPendingMs !== null && dependencies.now().getTime() - oldestPendingMs >= opts.maxPendingMs;
      if (pending.length >= chunkSize || tooOld) await flush();
      if (r.completed % 500 === 0) console.log(`[probe-mcp-endpoints] ${r.completed}/${items.length} probed`);
    }
  };
  await Promise.all(Array.from({ length: CONCURRENCY }, workerLoop));
  if (abortError !== null) throw abortError;
  await flush();
  r.notDispatched = Math.max(0, items.length - Math.min(cursor, items.length));
  return r;
}

function deadlineMinutesFrom(raw: string | undefined, fallback: number): number {
  const parsed = parseLimit(raw, fallback);
  if (!parsed.ok || parsed.value === null || parsed.value < 1) {
    throw new Error(`PROBE_DEADLINE_MINUTES unreadable: ${parsed.ok ? 'must be >= 1' : parsed.problem}`);
  }
  return parsed.value;
}

// ── main: single-invocation (legacy) mode ────────────────────────────────────
export async function probeMcpEndpoints(
  dependencies: ProbeExecutionDependencies = defaultDependencies,
  provenance: ProbeRunProvenance = provenanceFromEnvironment(),
): Promise<{
  probed: number; written: number; skippedDeletedServers: number; errors: number;
  byClass: Record<string, number>; probeRunId: string; deadlineHit: boolean;
}> {
  const startedAt = dependencies.now();
  // Mandatory and fail-closed: no endpoint selection or network activity may
  // begin until the authoritative run identity is durable.
  const probeRunId = await openProbeRun(startedAt, provenance, dependencies.query);
  const scanId = await openScanRun(startedAt, dependencies.query);
  const counts: ProbeRunCounts = {
    expected: 0, eligible: 0, attempted: 0, completed: 0,
    persisted: 0, notAttempted: 0, failedInternal: 0, excluded: 0,
  };
  const progress = newDispatchResult();

  try {
  // Deadline (2026-11-19): stop dispatching before the job's 120-min timeout kills the process and loses the
  // run's closing record. A sweep cut by the deadline is PARTIAL, never COMPLETE.
  const deadlineMinutes = deadlineMinutesFrom(process.env.PROBE_DEADLINE_MINUTES, LEGACY_DEADLINE_MINUTES_DEFAULT);
  const deadlineAtMs = startedAt.getTime() + deadlineMinutes * 60_000;

  const selection = await loadEligibleEndpoints(dependencies.query);
  let items = selection.items;
  const skippedDeletedServers = selection.skippedDeletedServers;

  counts.expected = items.length;
  const limitParsed = parseLimit(process.env.PROBE_LIMIT, Number.MAX_SAFE_INTEGER);
  if (!limitParsed.ok || limitParsed.value === null) {
    throw new Error(`PROBE_LIMIT unreadable: ${limitParsed.problem}`);
  }
  if (items.length > limitParsed.value) {
    console.log(`[probe-mcp-endpoints] PROBE_LIMIT=${limitParsed.value} — probing first ${limitParsed.value} of ${items.length} endpoints (smoke run, NOT a full scan)`);
    items = items.slice(0, limitParsed.value);
  }
  counts.eligible = items.length;
  counts.excluded = counts.expected - counts.eligible;
  await updateProbeRun(probeRunId, 'RUNNING', counts, null, dependencies.query);

  console.log(`[probe-mcp-endpoints] ${selection.servers} servers → ${items.length} endpoints; ${skippedDeletedServers} deleted servers skipped; deadline ${deadlineMinutes} min`);

  const dispatched = await dispatchProbes(items, probeRunId, dependencies, { deadlineAtMs, resumed: false }, progress);
  counts.completed = dispatched.completed;
  counts.attempted = dispatched.attempted;
  counts.notAttempted = dispatched.notAttempted;
  counts.persisted = dispatched.persisted;
  counts.failedInternal = dispatched.lost;
  const errors = dispatched.errors;
  const byClass = dispatched.byClass;
  const written = dispatched.persisted;

  const classStr = Object.entries(byClass).sort((a, b) => b[1] - a[1]).map(([k, v]) => `${k}=${v}`).join(' ');
  /* "ok probed=" is how mcp_reachability_panel() (pre-2026-11-19 definition) recognises a COMPLETE sweep. A
     deadline-cut sweep says "partial probed=" so the panel keeps showing the last complete sweep instead of a
     partial one. */
  const prefix = dispatched.deadlineHit ? 'partial' : errors > 0 ? 'error' : 'ok';
  const status = `${prefix} probed=${dispatched.deadlineHit ? counts.completed : items.length} ${classStr} skipped_deleted_servers=${skippedDeletedServers}${dispatched.deadlineHit ? ` not_dispatched=${dispatched.notDispatched} deadline_minutes=${deadlineMinutes}` : ''}`;
  const runState: ProbeRunState = dispatched.deadlineHit
    ? (counts.persisted > 0 ? 'PARTIAL' : 'FAILED')
    : counts.persisted === counts.completed
      ? 'COMPLETE'
      : counts.persisted > 0 ? 'PARTIAL' : 'FAILED';
  const failureCode = dispatched.deadlineHit ? 'DEADLINE_REACHED' : errors > 0 ? 'PROBE_ROW_PERSISTENCE_FAILED' : null;
  await updateProbeRun(probeRunId, runState, counts, failureCode, dependencies.query);
  await closeScanRun(scanId, { pages_fetched: null, servers_returned: written, status }, dependencies.query);

  if (dispatched.deadlineHit) {
    console.log(`::error title=Probe sweep cut at its deadline::${dispatched.notDispatched} of ${items.length} endpoints were not probed within ${deadlineMinutes} min; the run is ${runState}`);
  }
  console.log(`[probe-mcp-endpoints] done — probed=${counts.completed} of ${items.length} written=${written} errors=${errors}`);
  console.log(`[probe-mcp-endpoints] breakdown: ${classStr}`);
  return { probed: counts.completed, written, skippedDeletedServers, errors, byClass, probeRunId, deadlineHit: dispatched.deadlineHit };
  } catch (err) {
    // Any completed rows not already persisted or attributed to a failed
    // insert are censored collector losses (for example an unexpected worker
    // exception with rows still pending in memory).
    counts.completed = progress.completed;
    counts.attempted = progress.attempted;
    counts.notAttempted = progress.notAttempted;
    counts.persisted = progress.persisted;
    counts.failedInternal = counts.completed - counts.persisted;
    const terminalState: ProbeRunState = counts.persisted > 0 ? 'PARTIAL' : 'FAILED';
    try {
      await updateProbeRun(probeRunId, terminalState, counts, 'COLLECTOR_ABORTED', dependencies.query);
    } catch (closeErr) {
      console.error('[probe-mcp-endpoints] failed to finalize authoritative run:', closeErr instanceof Error ? closeErr.message : closeErr);
    }
    await closeScanRun(scanId, {
      pages_fetched: null,
      servers_returned: counts.persisted,
      status: `error probed=${counts.completed} collector_aborted`,
    }, dependencies.query);
    throw err;
  }
}

// ── main: resumable daily mode (PROBE_RUN_MODE=daily) ────────────────────────
/** A transaction on ONE pinned connection (BEGIN ... COMMIT, ROLLBACK on throw). */
export type TransactionRunner = <T>(fn: (tx: typeof q) => Promise<T>) => Promise<T>;

export const defaultTransaction: TransactionRunner = async (fn) => {
  const client = await connectWithRetry('probe-day-claim');
  try {
    await client.query('BEGIN');
    try {
      const tx = (async (text: string, params?: unknown[]) => (await client.query(text, params)).rows) as typeof q;
      const out = await fn(tx);
      await client.query('COMMIT');
      return out;
    } catch (err) {
      await client.query('ROLLBACK').catch(() => undefined);
      throw err;
    }
  } finally {
    client.release();
  }
};

/** Advisory-lock key for the daily claim; transaction-scoped, so it cannot leak through a pooled backend. */
export const DAY_RUN_LOCK_SQL = "SELECT pg_advisory_xact_lock(hashtextextended('aive:mcp-probe-day-run', 0))";

export interface DailyRunRecord {
  worker: 'probe-mcp-endpoints'; mode: 'daily';
  outcome: InvocationOutcome; probeRunId: string | null; scanRunId: string | null; invocation: number | null;
  storedBefore: number; storedAfter: number; remainingAfter: number;
  deadlineHit: boolean; continuationRequested: boolean; maxInvocations: number; errors: number;
  detail: string;
}

export interface DailyDependencies extends ProbeExecutionDependencies {
  transaction: TransactionRunner;
  /** Heartbeat timer; injectable so tests run without real intervals. Returns a stop function. */
  every?: (ms: number, fn: () => void) => () => void;
}

const defaultDailyDependencies: DailyDependencies = { ...defaultDependencies, transaction: defaultTransaction };

/** Count rows stored for a run (REACHABILITY), and how many of them recorded a sent request. */
async function storedTally(query: typeof q, runId: string): Promise<{ rows: number; attempted: number }> {
  const r = await query<{ rows: string; attempted: string }>(
    `SELECT count(*)::text AS rows, count(*) FILTER (WHERE probe_method IS NOT NULL)::text AS attempted
       FROM mcp_endpoint_probes WHERE probe_run_id = $1 AND observation_kind = 'REACHABILITY'`,
    [runId],
  );
  return { rows: Number(r[0]?.rows ?? 0), attempted: Number(r[0]?.attempted ?? 0) };
}

/** Close any earlier UTC day's run still RUNNING. Counts come from stored rows; never COMPLETE. */
async function closeEarlierDays(tx: typeof q, todayStart: string): Promise<string[]> {
  const stale = await tx<{ id: string; eligible: number }>(
    `SELECT id, eligible_endpoint_count AS eligible FROM mcp_probe_runs
      WHERE state = 'RUNNING' AND scheduled_for IS NOT NULL AND scheduled_for < $1
        AND scheduled_for = date_trunc('day', scheduled_for AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'`,
    [todayStart],
  );
  for (const run of stale) {
    const t = await storedTally(tx, run.id);
    const c = dayRunCounts({ universe: Math.max(run.eligible, t.rows), storedRows: t.rows, storedAttempted: t.attempted, lostThisInvocation: 0, lostAttempted: 0 });
    await updateProbeRun(run.id, t.rows > 0 ? 'PARTIAL' : 'FAILED', c, 'DAY_ENDED_INCOMPLETE', tx);
    console.log(`::warning title=Probe day run closed incomplete::run ${run.id} ended its UTC day with ${c.eligible - c.persisted} of ${c.eligible} endpoints unprobed`);
  }
  return stale.map((s) => s.id);
}

/**
 * One invocation of the resumable daily run. Exactly one invocation may work a day at a time; each one claims,
 * probes what is still missing until its deadline, records honest counts and leaves the run COMPLETE or RUNNING.
 */
export async function probeMcpEndpointsDaily(
  dependencies: DailyDependencies = defaultDailyDependencies,
  provenance: ProbeRunProvenance = provenanceFromEnvironment(),
): Promise<DailyRunRecord> {
  const startedAt = dependencies.now();
  const startMs = startedAt.getTime();
  const todayStart = utcDayStart(startMs);
  const deadlineMinutes = deadlineMinutesFrom(process.env.PROBE_DEADLINE_MINUTES, DAILY_DEADLINE_MINUTES_DEFAULT);
  const deadlineAtMs = startMs + deadlineMinutes * 60_000;
  const maxInvocations = maxInvocationsFrom(process.env.PROBE_MAX_INVOCATIONS_PER_DAY);
  const record: DailyRunRecord = {
    worker: 'probe-mcp-endpoints', mode: 'daily', outcome: 'ERROR', probeRunId: null, scanRunId: null,
    invocation: null, storedBefore: 0, storedAfter: 0, remainingAfter: 0, deadlineHit: false,
    continuationRequested: false, maxInvocations, errors: 0, detail: '',
  };
  if (process.env.PROBE_LIMIT !== undefined && process.env.PROBE_LIMIT.trim() !== '') {
    throw new Error('PROBE_LIMIT is a smoke-run cap and is refused in daily mode (a capped day run could never be COMPLETE); use PROBE_RUN_MODE=single');
  }

  // ── 1. Claim (one short transaction under the advisory lock) ──
  const claim = await dependencies.transaction(async (tx) => {
    await tx(DAY_RUN_LOCK_SQL);
    const nowMs = dependencies.now().getTime();
    const open = await tx<{ id: string; status: string | null; finished_at: string | null }>(
      `SELECT id, status, finished_at::text FROM scan_runs WHERE finished_at IS NULL AND status LIKE 'batch running run=%'`,
    );
    // Presumed-dead owners are closed visibly before anything else is decided.
    const deadOwners = open.filter((b) => !isLiveOwner(b, nowMs));
    for (const b of deadOwners) {
      const p = parseBatchStatus(b.status);
      await tx(`UPDATE scan_runs SET finished_at = now(), status = $2 WHERE id = $1 AND finished_at IS NULL`,
        [b.id, p ? batchStatus('abandoned', p.runId, p.invocation, new Date(p.heartbeatMs).toISOString(), 'reason=no_heartbeat') : 'batch abandoned unparseable']);
      console.log(`::warning title=Probe batch abandoned::an earlier invocation stopped heartbeating (scan_run ${b.id}); its unprobed endpoints are re-queued`);
    }
    const liveOpen = open.filter((b) => isLiveOwner(b, nowMs));
    if (liveOpen.length === 0) await closeEarlierDays(tx, todayStart);
    const todays = await tx<{ id: string; state: string }>(
      `SELECT id, state FROM mcp_probe_runs WHERE scheduled_for = $1 ORDER BY started_at DESC LIMIT 1`, [todayStart],
    );
    const today = todays[0] ?? null;
    let invocationsSoFar = 0;
    if (today) {
      const inv = await tx<{ n: string }>(`SELECT count(*)::text AS n FROM scan_runs WHERE status LIKE $1`, [`batch % run=${today.id} %`]);
      invocationsSoFar = Number(inv[0]?.n ?? 0);
    }
    const decision = decideClaim({ openBatches: liveOpen, today, invocationsSoFar, maxInvocations, nowMs });
    if (decision.kind === 'MAX_INVOCATIONS') {
      const t = await storedTally(tx, decision.runId);
      const elig = await tx<{ eligible: number }>(`SELECT eligible_endpoint_count AS eligible FROM mcp_probe_runs WHERE id = $1`, [decision.runId]);
      const c = dayRunCounts({ universe: Math.max(elig[0]?.eligible ?? 0, t.rows), storedRows: t.rows, storedAttempted: t.attempted, lostThisInvocation: 0, lostAttempted: 0 });
      await updateProbeRun(decision.runId, t.rows > 0 ? 'PARTIAL' : 'FAILED', c, 'MAX_INVOCATIONS_REACHED', tx);
      return { decision, scanRunId: null as string | null, runId: decision.runId };
    }
    if (decision.kind !== 'ADOPT' && decision.kind !== 'OPEN') return { decision, scanRunId: null as string | null, runId: null as string | null };
    let runId: string;
    if (decision.kind === 'OPEN') {
      runId = await openProbeRun(startedAt, { ...provenance, scheduledFor: todayStart }, tx);
    } else {
      runId = decision.runId;
    }
    const hb = new Date(dependencies.now().getTime()).toISOString();
    const ins = await tx<{ id: string }>(`INSERT INTO scan_runs (started_at, status) VALUES ($1, $2) RETURNING id`,
      [startedAt.toISOString(), batchStatus('running', runId, decision.invocation, hb)]);
    return { decision, scanRunId: ins[0]?.id ?? null, runId };
  });

  record.probeRunId = claim.runId;
  record.scanRunId = claim.scanRunId;
  const d = claim.decision;
  if (d.kind === 'OWNED_ELSEWHERE') {
    record.outcome = 'OWNED_ELSEWHERE';
    record.detail = `invocation ${d.ownerInvocation} of run ${d.ownerRunId} holds a live lease; this invocation did no work`;
    console.log(`[probe-mcp-endpoints] ${record.detail}`);
    return record;
  }
  if (d.kind === 'ALREADY_COMPLETE') {
    record.outcome = 'ALREADY_COMPLETE'; record.detail = `today's run ${d.runId} is already COMPLETE`;
    console.log(`[probe-mcp-endpoints] ${record.detail}`);
    return record;
  }
  if (d.kind === 'DAY_CLOSED') {
    record.outcome = 'DAY_CLOSED'; record.detail = `today's run ${d.runId} is ${d.state}; it is not reopened`;
    console.log(`::error title=Probe day run closed::${record.detail}`);
    return record;
  }
  if (d.kind === 'MAX_INVOCATIONS') {
    record.outcome = 'MAX_INVOCATIONS';
    record.detail = `run ${d.runId} used ${d.invocations} of ${maxInvocations} invocations without finishing; closed PARTIAL (MAX_INVOCATIONS_REACHED)`;
    console.log(`::error title=Probe day run hit its invocation ceiling::${record.detail}`);
    return record;
  }
  if (!claim.runId || !claim.scanRunId) throw new Error('daily claim returned no run or batch identity; refusing to probe');
  const runId = claim.runId;
  const scanRunId = claim.scanRunId;
  const invocation = d.invocation;
  record.invocation = invocation;

  // ── 2. Heartbeat / ownership ──
  let ownershipLost = false;
  let lastHeartbeatOkMs = dependencies.now().getTime();
  let inFlightHeartbeat: Promise<void> | null = null;
  const heartbeat = (): Promise<void> => {
    if (ownershipLost) return Promise.resolve();
    if (!inFlightHeartbeat) inFlightHeartbeat = writeHeartbeat().finally(() => { inFlightHeartbeat = null; });
    return inFlightHeartbeat;
  };
  /* Checked before EVERY dispatch. A worker that resumes after a long freeze (event loop blocked, host paused)
     re-verifies its lease before sending anything new, so a superseded owner's duplicate requests are limited
     to the ones already in flight when it froze. */
  let selfFenced = false;
  const shouldStop = async (): Promise<boolean> => {
    if (ownershipLost || selfFenced) return true;
    if (dependencies.now().getTime() - lastHeartbeatOkMs > HEARTBEAT_MS) await heartbeat();
    if (!ownershipLost && dependencies.now().getTime() - lastHeartbeatOkMs > SELF_FENCE_MS) {
      selfFenced = true;
      console.log(`::error title=Probe self-fenced::no heartbeat confirmed for ${Math.round(SELF_FENCE_MS / 60_000)} min; this invocation stops dispatching before its lease can be taken over`);
    }
    return ownershipLost || selfFenced;
  };
  const writeHeartbeat = async (): Promise<void> => {
    try {
      const rows = await dependencies.query<{ id: string }>(
        `UPDATE scan_runs SET status = $2 WHERE id = $1 AND finished_at IS NULL AND status LIKE 'batch running run=%' RETURNING id`,
        [scanRunId, batchStatus('running', runId, invocation, dependencies.now().toISOString())],
      );
      if (rows.length > 0) lastHeartbeatOkMs = dependencies.now().getTime();
      if (rows.length === 0) {
        ownershipLost = true;
        console.log(`::error title=Probe lease lost::scan_run ${scanRunId} was taken over (presumed dead); this invocation stops dispatching`);
      }
    } catch (err) {
      // A failed heartbeat is not proof of lost ownership; the next one decides. Logged, never silent.
      console.warn('[probe-mcp-endpoints] heartbeat write failed:', err instanceof Error ? err.message : err);
    }
  };
  const every = dependencies.every ?? ((ms: number, fn: () => void) => { const t = setInterval(fn, ms); t.unref(); return () => clearInterval(t); });
  const stopTimer = every(HEARTBEAT_MS, () => { void heartbeat(); });

  try {
    // ── 3. Remaining work ──
    const selection = await loadEligibleEndpoints(dependencies.query);
    const doneRows = await dependencies.query<{ server_id: string; endpoint_url: string }>(
      `SELECT server_id::text, endpoint_url FROM mcp_endpoint_probes WHERE probe_run_id = $1 AND observation_kind = 'REACHABILITY'`,
      [runId],
    );
    const done = new Set(doneRows.map((r) => endpointKey({ serverId: r.server_id, url: r.endpoint_url })));
    const plan = planRemaining(selection.items, done);
    const before = await storedTally(dependencies.query, runId);
    record.storedBefore = before.rows;
    await updateProbeRun(runId, 'RUNNING', dayRunCounts({ universe: plan.universe, storedRows: before.rows, storedAttempted: before.attempted, lostThisInvocation: 0, lostAttempted: 0 }), null, dependencies.query);
    const needed = invocationsNeeded(plan.universe, deadlineMinutes);
    console.log(`[probe-mcp-endpoints] daily run ${runId} invocation ${invocation}/${maxInvocations}: universe ${plan.universe}, stored ${before.rows}, remaining ${plan.remaining.length} (${plan.removedSinceStored} stored endpoint(s) no longer eligible); deadline ${deadlineMinutes} min; ~${needed} invocation(s) needed for a full day at the measured rate`);
    if (needed > maxInvocations) {
      console.log(`::warning title=Probe invocation budget insufficient::~${needed} invocations of ${deadlineMinutes} min are needed for ${plan.universe} endpoints but at most ${maxInvocations} are allowed per day; the day will end PARTIAL`);
    }

    // ── 4. Probe until done, deadline or lost lease ──
    const r = await dispatchProbes(plan.remaining, runId, dependencies, {
      deadlineAtMs, shouldStop, onFlushed: heartbeat, resumed: true,
      chunkSize: DAILY_INSERT_CHUNK, maxPendingMs: DAILY_MAX_PENDING_MS,
    });
    record.deadlineHit = r.deadlineHit;
    record.errors = r.errors;

    // ── 5. Honest counts from stored rows + this invocation's losses ──
    const after = await storedTally(dependencies.query, runId);
    record.storedAfter = after.rows;
    const stillMissing = plan.remaining.length - (after.rows - before.rows);
    record.remainingAfter = Math.max(0, stillMissing);
    const counts = dayRunCounts({ universe: plan.universe, storedRows: after.rows, storedAttempted: after.attempted, lostThisInvocation: r.lost, lostAttempted: r.lostAttempted });
    const state = ownershipLost ? 'RUNNING' : finishState(record.remainingAfter, r.lost);
    if (!ownershipLost) {
      await updateProbeRun(runId, state, counts, r.errors > 0 ? 'PROBE_ROW_PERSISTENCE_FAILED' : null, dependencies.query);
    }
    const classStr = Object.entries(r.byClass).sort((a, b) => b[1] - a[1]).map(([k, v]) => `${k}=${v}`).join(' ');
    const reason = ownershipLost ? 'lease_lost' : selfFenced ? 'self_fenced' : state === 'COMPLETE' ? 'complete' : r.deadlineHit ? 'deadline' : r.errors > 0 ? 'persistence_errors' : 'incomplete';
    await dependencies.query(
      `UPDATE scan_runs SET finished_at = now(), servers_returned = $2, status = $3 WHERE id = $1 AND finished_at IS NULL`,
      [scanRunId, after.rows - before.rows, batchStatus(ownershipLost ? 'superseded' : 'done', runId, invocation, dependencies.now().toISOString(),
        `state=${state} probed=${r.completed} stored=${after.rows - before.rows} remaining=${record.remainingAfter} reason=${reason} ${classStr}`)],
    );
    record.outcome = state === 'COMPLETE' ? 'COMPLETE' : 'CONTINUE';
    record.continuationRequested = record.outcome === 'CONTINUE' && !ownershipLost && invocation < maxInvocations;
    record.detail = `run ${runId} ${state}: stored ${before.rows} -> ${after.rows}, remaining ${record.remainingAfter}, reason ${reason}`;
    if (record.outcome === 'CONTINUE' && invocation >= maxInvocations) {
      console.log(`::error title=Probe day run out of invocations::${record.detail}; no continuation is allowed, the next claim closes it PARTIAL`);
    }
    console.log(`[probe-mcp-endpoints] ${record.detail}`);
    return record;
  } catch (err) {
    record.outcome = 'ERROR';
    record.detail = err instanceof Error ? err.message : String(err);
    try {
      await dependencies.query(
        `UPDATE scan_runs SET finished_at = now(), status = $2 WHERE id = $1 AND finished_at IS NULL`,
        [scanRunId, batchStatus('error', runId, invocation, dependencies.now().toISOString(), `detail=${record.detail.slice(0, 200)}`)],
      );
    } catch (closeErr) {
      // The batch stays 'running'; with no heartbeat the next claim marks it abandoned. Recoverable, visible.
      console.error('[probe-mcp-endpoints] could not close the batch row:', closeErr instanceof Error ? closeErr.message : closeErr);
    }
    throw err;
  } finally {
    stopTimer();
  }
}

/** Write the run record for the workflow's post-step, and the continuation output. Never throws. */
function writeRunArtifacts(record: DailyRunRecord): void {
  try {
    const path = process.env.RUN_RECORD_PATH;
    if (path) writeFileSync(path, JSON.stringify(record));
    const out = process.env.GITHUB_OUTPUT;
    if (out) appendFileSync(out, `continuation=${record.continuationRequested ? 'true' : 'false'}\noutcome=${record.outcome}\n`);
  } catch (err) {
    console.error('[probe-mcp-endpoints] could not write run artifacts:', err instanceof Error ? err.message : err);
  }
}

// ── standalone runner (also the GHA daily-workflow entrypoint) ──────────────
if (require.main === module) {
  const mode = (process.env.PROBE_RUN_MODE ?? 'single').trim();
  if (mode === 'daily') {
    runWorkerMain('probe-mcp-endpoints', () => probeMcpEndpointsDaily())
      .then(async (record) => {
        writeRunArtifacts(record);
        if (record.outcome === 'COMPLETE' || record.outcome === 'CONTINUE') await assertProbeFreshness();
        await endIngestPool();
        process.exit(exitCodeFor(record.outcome, record.errors));
      })
      .catch(async (e) => {
        console.error(e);
        writeRunArtifacts({ worker: 'probe-mcp-endpoints', mode: 'daily', outcome: 'ERROR', probeRunId: null, scanRunId: null, invocation: null, storedBefore: 0, storedAfter: 0, remainingAfter: 0, deadlineHit: false, continuationRequested: false, maxInvocations: 0, errors: 1, detail: e instanceof Error ? e.message : String(e) });
        await endIngestPool();
        process.exit(1);
      });
  } else if (mode === 'single') {
    runWorkerMain('probe-mcp-endpoints', () => probeMcpEndpoints())
      .then(async (r) => {
        const path = process.env.RUN_RECORD_PATH;
        if (path) {
          try { writeFileSync(path, JSON.stringify({ worker: 'probe-mcp-endpoints', mode: 'single', outcome: r.deadlineHit ? 'PARTIAL' : r.errors > 0 ? 'ERROR' : 'COMPLETE', probeRunId: r.probeRunId, written: r.written })); }
          catch (err) { console.error('[probe-mcp-endpoints] could not write run record:', err instanceof Error ? err.message : err); }
        }
        await assertProbeFreshness();
        await endIngestPool();
        process.exit(r.errors > 0 || r.deadlineHit ? 1 : 0);
      })
      .catch(async (e) => { console.error(e); await endIngestPool(); process.exit(1); });
  } else {
    console.error(`[probe-mcp-endpoints] PROBE_RUN_MODE=${JSON.stringify(mode)} is not 'single' or 'daily'`);
    process.exit(1);
  }
}
