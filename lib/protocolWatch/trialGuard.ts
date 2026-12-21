/**
 * Protocol Watch monitoring-trial guard (M1, 2026-11-06). Pure decision logic; no I/O.
 *
 * A GitHub repository variable never expires, so PROTOCOL_WATCH_ENABLED=true alone would keep collecting until a
 * person removes it. This guard runs as the first step of every Protocol Watch job (scheduled or manual) and decides,
 * from the trial window and the run receipts already in protocol_watch_runs, whether the collector may run.
 * It needs no person and no machine: expiry and the automatic stop rules hold even if the owner is unavailable.
 *
 * Fail-closed: no window, an unparseable window, an expired window, or a window longer than MAX_TRIAL_DAYS => skip.
 * Latching stop rules (a stop persists because no further run happens; resuming needs an owner decision):
 *   - the latest finished run FAILED or was ABANDONED;
 *   - the two latest finished runs were both PARTIAL;
 *   - the latest finished run wrote more than OBSERVATION_SURGE_LIMIT observations (review required).
 * PROTOCOL_WATCH_TRIAL_ACK may name the run_key of a reviewed run; that run and older ones are ignored by the stop
 * rules (the window check still applies).
 *
 * STANDING AUTHORIZATION (2026-12-03). PROTOCOL_WATCH_STANDING exactly 'true' replaces the trial window with a standing
 * owner approval: the window check (missing / invalid / expired / longer than MAX_TRIAL_DAYS) is not applied, so the
 * window may be absent or stale. Every latching stop rule above still applies unchanged, and the ACK keeps its meaning;
 * standing never acknowledges anything by itself (a surge stays latched until a person sets PROTOCOL_WATCH_TRIAL_ACK).
 * Decision code STANDING_AUTHORIZED. Standing absent or anything but 'true' => exactly the trial behaviour above.
 * Collection stopped by a latch or by a missing authorization is alerted by workers/ingest-watchdog.ts (check 14).
 * Not decidable here (checked by the attended review instead): MCP-lane connection-limit failures in other
 * workflows, writes outside the evidence tables (prevented structurally by the store), and signal wording
 * (platform-side, fixed templates).
 */
export const OBSERVATION_SURGE_LIMIT = 50;
export const MAX_TRIAL_DAYS = 15;
const DAY_MS = 86_400_000;

export type TrialRunStatus = 'RUNNING' | 'SUCCEEDED' | 'PARTIAL' | 'FAILED' | 'ABANDONED';
export interface TrialRun { runKey: string; status: TrialRunStatus; observationsWritten: number; startedAt: string }

export type TrialDecisionCode =
  | 'OK' | 'NO_TRIAL_WINDOW' | 'INVALID_TRIAL_WINDOW' | 'TRIAL_WINDOW_TOO_LONG' | 'TRIAL_EXPIRED'
  | 'LAST_RUN_FAILED' | 'TWO_CONSECUTIVE_PARTIAL' | 'OBSERVATION_SURGE' | 'STANDING_AUTHORIZED';
export type TrialStopCode = 'LAST_RUN_FAILED' | 'TWO_CONSECUTIVE_PARTIAL' | 'OBSERVATION_SURGE';

/** PROTOCOL_WATCH_STANDING: only the exact string 'true' enables standing mode. */
export function isStanding(raw: string | undefined | null): boolean {
  return raw === 'true';
}
export interface TrialDecision { proceed: boolean; code: TrialDecisionCode; reason: string }

/** Strict ISO-8601 UTC instant (e.g. 2026-11-21T00:00:00Z). Anything else is invalid, never guessed. */
export function parseTrialUntil(raw: string | undefined | null): Date | null | 'MISSING' {
  const v = (raw ?? '').trim();
  if (!v) return 'MISSING';
  const m = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})(?::(\d{2})(?:\.\d{1,3})?)?Z$/.exec(v);
  if (!m) return null;
  const t = Date.parse(v);
  if (!Number.isFinite(t)) return null;
  const d = new Date(t);
  // Round-trip: Date.parse rolls impossible values over (2026-02-30 -> Mar 2, hour 24 -> next day). Reject them.
  if (d.getUTCFullYear() !== Number(m[1]) || d.getUTCMonth() + 1 !== Number(m[2]) || d.getUTCDate() !== Number(m[3])
    || d.getUTCHours() !== Number(m[4]) || d.getUTCMinutes() !== Number(m[5]) || d.getUTCSeconds() !== Number(m[6] ?? '0')) return null;
  return d;
}

/**
 * The latching stop rules alone (no window). Shared with workers/ingest-watchdog.ts so the watchdog calls a latch
 * exactly as the guard does. null = no stop rule tripped.
 */
export function latchedStop(runs: readonly TrialRun[], ackRunKey?: string | null): (TrialDecision & { proceed: false; code: TrialStopCode }) | null {
  const finished = [...runs].filter((r) => r.status !== 'RUNNING').sort((a, b) => b.startedAt.localeCompare(a.startedAt));
  const ackIdx = ackRunKey ? finished.findIndex((r) => r.runKey === ackRunKey) : -1;
  const considered = ackIdx >= 0 ? finished.slice(0, ackIdx) : finished;
  const [latest, previous] = considered;
  if (latest && (latest.status === 'FAILED' || latest.status === 'ABANDONED')) {
    return { proceed: false, code: 'LAST_RUN_FAILED', reason: `Latest run ${latest.runKey} ended ${latest.status}; stopped until reviewed.` };
  }
  if (latest?.status === 'PARTIAL' && previous?.status === 'PARTIAL') {
    return { proceed: false, code: 'TWO_CONSECUTIVE_PARTIAL', reason: `Runs ${previous.runKey} and ${latest.runKey} were both PARTIAL; stopped until reviewed.` };
  }
  if (latest && latest.observationsWritten > OBSERVATION_SURGE_LIMIT) {
    return { proceed: false, code: 'OBSERVATION_SURGE', reason: `Run ${latest.runKey} wrote ${latest.observationsWritten} observations (> ${OBSERVATION_SURGE_LIMIT}); stopped until reviewed against upstream activity.` };
  }
  return null;
}

export function decideTrial(input: { now: Date; untilRaw: string | undefined | null; ackRunKey?: string | null; runs: readonly TrialRun[]; standing?: boolean }): TrialDecision {
  if (input.standing === true) {
    // Standing approval: no window check at all; the latching stop rules are the only gate.
    return latchedStop(input.runs, input.ackRunKey)
      ?? { proceed: true, code: 'STANDING_AUTHORIZED', reason: 'Standing authorization (PROTOCOL_WATCH_STANDING=true); no stop rule tripped.' };
  }
  const until = parseTrialUntil(input.untilRaw);
  if (until === 'MISSING') return { proceed: false, code: 'NO_TRIAL_WINDOW', reason: 'PROTOCOL_WATCH_TRIAL_UNTIL is not set; collection runs only inside an explicit trial window.' };
  if (until === null) return { proceed: false, code: 'INVALID_TRIAL_WINDOW', reason: 'PROTOCOL_WATCH_TRIAL_UNTIL is not a strict ISO-8601 UTC instant (e.g. 2026-11-21T00:00:00Z).' };
  if (input.now.getTime() >= until.getTime()) return { proceed: false, code: 'TRIAL_EXPIRED', reason: `Trial window ended at ${until.toISOString()}.` };
  if (until.getTime() - input.now.getTime() > MAX_TRIAL_DAYS * DAY_MS) return { proceed: false, code: 'TRIAL_WINDOW_TOO_LONG', reason: `Trial window ends more than ${MAX_TRIAL_DAYS} days from now; refusing.` };

  return latchedStop(input.runs, input.ackRunKey) ?? { proceed: true, code: 'OK', reason: `Inside the trial window (until ${until.toISOString()}); no stop rule tripped.` };
}

/**
 * How a guard decision SURFACES (2026-12-21). The decision itself (proceed or not) is unchanged; this only says how
 * loudly a skip is reported, because a latched stop looked exactly like an intended one: from 2026-12-17 to 12-21
 * every scheduled run was green while collection was halted by TWO_CONSECUTIVE_PARTIAL (one source 404 upstream),
 * and the only signal was a comment on the long-open Ingest Watchdog alert issue.
 *   COLLECT              proceed (OK / STANDING_AUTHORIZED)                       green
 *   STOPPED_BY_DESIGN    no window / window expired: the owner's intended stop     green (as before; must not page)
 *   HALTED_NEEDS_REVIEW  a latching stop rule holds: a person must review + ACK    red, exit 2 (own alert issue)
 *   MISCONFIGURED        the window variable is invalid or too long                red, exit 2
 */
export type GuardSurface = 'COLLECT' | 'STOPPED_BY_DESIGN' | 'HALTED_NEEDS_REVIEW' | 'MISCONFIGURED';
export const GUARD_EXIT_HALTED = 2;

export function guardSurface(code: TrialDecisionCode): GuardSurface {
  switch (code) {
    case 'OK': case 'STANDING_AUTHORIZED': return 'COLLECT';
    case 'NO_TRIAL_WINDOW': case 'TRIAL_EXPIRED': return 'STOPPED_BY_DESIGN';
    case 'INVALID_TRIAL_WINDOW': case 'TRIAL_WINDOW_TOO_LONG': return 'MISCONFIGURED';
    case 'LAST_RUN_FAILED': case 'TWO_CONSECUTIVE_PARTIAL': case 'OBSERVATION_SURGE': return 'HALTED_NEEDS_REVIEW';
  }
}

export interface GuardReport { surface: GuardSurface; exitCode: 0 | 2; summary: string[]; annotation: string | null }

/**
 * Everything the guard step prints, as a pure function of the decision and the receipts it saw. A halt names the newest
 * finished run, so "evidence is stale since X" is explicit instead of implied by silence.
 */
export function guardReport(decision: TrialDecision, runs: readonly TrialRun[] = [], ackRunKey: string | null = null): GuardReport {
  const surface = guardSurface(decision.code);
  const newest = runs.filter((r) => r.status !== 'RUNNING').sort((a, b) => b.startedAt.localeCompare(a.startedAt))[0];
  const summary = [`- collection state: **${surface}**`];
  if (newest) summary.push(`- newest finished run: ${newest.runKey} (${newest.status}, started ${newest.startedAt})`);
  if (surface === 'HALTED_NEEDS_REVIEW') {
    summary.push(`- evidence is STALE: nothing has been collected since ${newest ? newest.startedAt : 'an unknown time'}`);
    summary.push(`- to resume: review the run(s) named above, fix the cause, then set PROTOCOL_WATCH_TRIAL_ACK to the reviewed run_key${ackRunKey ? ` (currently ${ackRunKey}, which does not cover them)` : ''}`);
  }
  const annotation = surface === 'HALTED_NEEDS_REVIEW' ? `::error title=Protocol Watch halted (${decision.code})::${decision.reason} Collection is stopped until reviewed; this run collected nothing.`
    : surface === 'MISCONFIGURED' ? `::error title=Protocol Watch misconfigured (${decision.code})::${decision.reason}`
    : surface === 'STOPPED_BY_DESIGN' ? `::notice title=Protocol Watch not authorized (${decision.code})::${decision.reason}`
    : null;
  return { surface, exitCode: surface === 'HALTED_NEEDS_REVIEW' || surface === 'MISCONFIGURED' ? GUARD_EXIT_HALTED : 0, summary, annotation };
}
