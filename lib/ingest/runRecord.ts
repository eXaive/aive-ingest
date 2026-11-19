/**
 * lib/ingest/runRecord.ts — the hand-off between an MCP worker and its workflow's "verify run record" post-step.
 *
 * WHY. A green job is not evidence that a run finished (2026-10-14..10-28: 15 green discover jobs, 0 closed run
 * records). Each worker now writes a small JSON record naming the run row(s) it opened and how it ended; the
 * post-step (scripts/assert-run-record.ts) re-reads those rows from the database and fails the job unless they
 * show a legitimate terminal or continuation state. No record at all = the worker never reached its end = red.
 *
 * Pure judgement lives here so it can be tested without a database; the script only gathers facts.
 */
import { writeFileSync } from 'node:fs';

export type RunRecord =
  | { worker: 'probe-mcp-endpoints'; mode: 'single'; outcome: string; probeRunId: string; written: number }
  | {
      worker: 'probe-mcp-endpoints'; mode: 'daily'; outcome: string; probeRunId: string | null; scanRunId: string | null;
      invocation: number | null; storedBefore: number; storedAfter: number; remainingAfter: number;
      continuationRequested: boolean; errors: number;
    }
  | { worker: 'discover-mcp-servers'; outcome: string; scanRunId: string | null; written: number }
  | { worker: 'collect-mcp-tools'; outcome: string; toolCollectionRunId: string; referenceSweepFinishedAt: string | null };

/** Write the record if RUN_RECORD_PATH is set. Never throws: a failed write surfaces as RUN_RECORD_MISSING. */
export function writeRunRecord(record: Record<string, unknown>): void {
  const path = process.env.RUN_RECORD_PATH;
  if (!path) return;
  try { writeFileSync(path, JSON.stringify(record)); }
  catch (err) { console.error('[run-record] could not write the run record:', err instanceof Error ? err.message : err); }
}

/** Facts the post-step reads from the database for the ids in a record. null = row not found. */
export interface RunFacts {
  probeRun?: { state: string } | null;
  scanRun?: { finished: boolean; status: string | null } | null;
  storedRowsForRun?: number;
  toolRun?: { state: string } | null;
}

export interface Verdict { ok: boolean; code: string; detail: string }

const TERMINAL = new Set(['COMPLETE', 'PARTIAL', 'FAILED', 'CANCELLED']);
const ok = (detail: string): Verdict => ({ ok: true, code: 'RUN_RECORD_OK', detail });
const bad = (code: string, detail: string): Verdict => ({ ok: false, code, detail });

/** Judge one record against database facts. Pure. */
export function judgeRunRecord(record: unknown, facts: RunFacts): Verdict {
  if (record === null || record === undefined) return bad('RUN_RECORD_MISSING', 'the worker wrote no run record: it did not reach its end (hollow or killed)');
  const r = record as Record<string, unknown>;
  switch (r.worker) {
    case 'probe-mcp-endpoints': {
      if (r.mode === 'single') {
        if (typeof r.probeRunId !== 'string') return bad('RUN_ID_MISSING', 'single-mode probe record has no probeRunId');
        if (!facts.probeRun) return bad('RUN_ROW_MISSING', `mcp_probe_runs ${r.probeRunId} not found`);
        if (!TERMINAL.has(facts.probeRun.state)) return bad('RUN_NOT_CLOSED', `mcp_probe_runs ${r.probeRunId} is still ${facts.probeRun.state}`);
        return ok(`probe run ${r.probeRunId} ${facts.probeRun.state}`);
      }
      const outcome = String(r.outcome);
      if (outcome === 'OWNED_ELSEWHERE' || outcome === 'ALREADY_COMPLETE') return ok(`no-work outcome ${outcome}`);
      if (outcome === 'ERROR' || outcome === 'MAX_INVOCATIONS' || outcome === 'DAY_CLOSED') return bad(`OUTCOME_${outcome}`, 'the invocation ended in a state that needs attention');
      if (typeof r.probeRunId !== 'string' || typeof r.scanRunId !== 'string') return bad('RUN_ID_MISSING', `daily outcome ${outcome} without run and batch ids`);
      if (!facts.probeRun) return bad('RUN_ROW_MISSING', `mcp_probe_runs ${r.probeRunId} not found`);
      if (!facts.scanRun) return bad('BATCH_ROW_MISSING', `scan_runs ${r.scanRunId} not found`);
      if (!facts.scanRun.finished || /^batch running /.test(facts.scanRun.status ?? '')) return bad('BATCH_NOT_CLOSED', `scan_runs ${r.scanRunId} is still open`);
      const stored = facts.storedRowsForRun ?? -1;
      if (stored < Number(r.storedAfter)) return bad('ROWS_NOT_FOUND', `record claims ${String(r.storedAfter)} stored rows, database has ${stored}`);
      if (outcome === 'COMPLETE') {
        return facts.probeRun.state === 'COMPLETE' ? ok(`day run ${r.probeRunId} COMPLETE`) : bad('STATE_MISMATCH', `record says COMPLETE, run is ${facts.probeRun.state}`);
      }
      if (outcome === 'CONTINUE') {
        if (facts.probeRun.state !== 'RUNNING') return bad('STATE_MISMATCH', `record says CONTINUE, run is ${facts.probeRun.state}`);
        // Legitimate continuation = this invocation stored something. Zero progress with work remaining is a stall.
        if (Number(r.storedAfter) <= Number(r.storedBefore) && Number(r.remainingAfter) > 0) return bad('NO_PROGRESS', 'the invocation stored nothing while work remained');
        return ok(`day run ${r.probeRunId} continues: stored ${String(r.storedBefore)} -> ${String(r.storedAfter)}, remaining ${String(r.remainingAfter)}`);
      }
      return bad('UNKNOWN_OUTCOME', `outcome ${outcome}`);
    }
    case 'discover-mcp-servers': {
      if (typeof r.scanRunId !== 'string') return bad('RUN_ID_MISSING', 'discover record has no scanRunId (scan_runs insert failed)');
      if (!facts.scanRun) return bad('RUN_ROW_MISSING', `scan_runs ${r.scanRunId} not found`);
      if (!facts.scanRun.finished || facts.scanRun.status === 'running') return bad('RUN_NOT_CLOSED', `scan_runs ${r.scanRunId} is still running`);
      if (!(Number(r.written) > 0)) return bad('NOTHING_WRITTEN', 'the sweep wrote no rows');
      return ok(`discover sweep ${r.scanRunId} closed: ${facts.scanRun.status?.slice(0, 80) ?? ''}`);
    }
    case 'collect-mcp-tools': {
      if (typeof r.toolCollectionRunId !== 'string') return bad('RUN_ID_MISSING', 'tools record has no run id');
      if (!facts.toolRun) return bad('RUN_ROW_MISSING', `mcp_tool_collection_runs ${r.toolCollectionRunId} not found`);
      if (!TERMINAL.has(facts.toolRun.state)) return bad('RUN_NOT_CLOSED', `tool collection run is still ${facts.toolRun.state}`);
      return ok(`tool collection run ${r.toolCollectionRunId} ${facts.toolRun.state}`);
    }
    default:
      return bad('UNKNOWN_WORKER', `record names an unknown worker ${String(r.worker)}`);
  }
}
