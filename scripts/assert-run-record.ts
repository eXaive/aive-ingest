/**
 * Workflow post-step: "Verify run record". Reads RUN_RECORD_PATH (written by the worker), re-reads the named run
 * rows from the database (SELECT only) and exits 1 unless they show a legitimate terminal or continuation state.
 * See lib/ingest/runRecord.ts for why a green worker step is not enough.
 *
 * Env: RUN_RECORD_PATH, AIVE_INGEST_DATABASE_URL. Prints ids, states and counts only (this repo is public).
 */
import { existsSync, readFileSync } from 'node:fs';
import { q, endIngestPool } from '../lib/ingest/db';
import { judgeRunRecord, type RunFacts } from '../lib/ingest/runRecord';

async function main(): Promise<number> {
  const path = process.env.RUN_RECORD_PATH;
  let record: Record<string, unknown> | null = null;
  if (path && existsSync(path)) {
    try { record = JSON.parse(readFileSync(path, 'utf8')); } catch { record = null; }
  }
  const facts: RunFacts = {};
  if (record) {
    const id = (k: string) => (typeof record![k] === 'string' ? (record![k] as string) : null);
    const probeRunId = id('probeRunId');
    const scanRunId = id('scanRunId');
    const toolRunId = id('toolCollectionRunId');
    if (probeRunId) {
      facts.probeRun = (await q<{ state: string }>('SELECT state FROM mcp_probe_runs WHERE id = $1', [probeRunId]))[0] ?? null;
      const n = await q<{ n: string }>(`SELECT count(*)::text AS n FROM mcp_endpoint_probes WHERE probe_run_id = $1 AND observation_kind = 'REACHABILITY'`, [probeRunId]);
      facts.storedRowsForRun = Number(n[0]?.n ?? 0);
    }
    if (scanRunId) {
      const s = (await q<{ finished: boolean; status: string | null }>('SELECT finished_at IS NOT NULL AS finished, status FROM scan_runs WHERE id = $1', [scanRunId]))[0];
      facts.scanRun = s ?? null;
    }
    if (toolRunId) facts.toolRun = (await q<{ state: string }>('SELECT state FROM mcp_tool_collection_runs WHERE id = $1', [toolRunId]))[0] ?? null;
  }
  const v = judgeRunRecord(record, facts);
  if (v.ok) {
    console.log(`[assert-run-record] ${v.code}: ${v.detail}`);
    return 0;
  }
  console.log(`::error title=Run record check failed: ${v.code}::${v.detail}`);
  console.error(`[assert-run-record] ${v.code}: ${v.detail}`);
  return 1;
}

main()
  .then(async (code) => { await endIngestPool(); process.exit(code); })
  .catch(async (e) => { console.error('[assert-run-record] could not verify:', e instanceof Error ? e.message : e); await endIngestPool(); process.exit(1); });
