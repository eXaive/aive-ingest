/**
 * The dashboard refresh's caller-level timeout (workers/ingest-mcp-registry.ts queryWithCallerTimeout).
 *
 *  - PURE (always): statement shape, bounds.
 *  - DISPOSABLE POSTGRES (when MCP_PHASE1_DISPOSABLE_PG_URL is a loopback DB): a role whose default
 *    statement_timeout is 1 s (standing in for aive_ingest's 120 s) runs a 2 s statement through the helper and
 *    succeeds; the SAME pooled connection is back to 1 s right after COMMIT (other queries are unaffected); a
 *    statement longer than the caller timeout fails with 57014 and leaves the connection usable; a function-level
 *    SET cannot do the same (the 2026-10-02 finding, re-proved).
 *
 * Run: npx tsx scripts/verify-caller-timeout.ts
 */
import assert from 'node:assert/strict';
import { Pool } from 'pg';
import { callerTimeoutStatements, queryWithCallerTimeout, DASHBOARD_REFRESH_TIMEOUT_SECONDS } from '../workers/ingest-mcp-registry';

assert.deepEqual(callerTimeoutStatements('SELECT 1', 270), ['BEGIN', "SET LOCAL statement_timeout = '270s'", 'SELECT 1', 'COMMIT']);
assert.throws(() => callerTimeoutStatements('SELECT 1', 0));
assert.throws(() => callerTimeoutStatements('SELECT 1', 601));
assert.equal(DASHBOARD_REFRESH_TIMEOUT_SECONDS, 270);
console.log('  pure: SET LOCAL inside one transaction, bounded 1-600 s; dashboard budget 270 s');

async function db(url: string): Promise<void> {
  const host = new URL(url).hostname;
  if (host !== '127.0.0.1' && host !== 'localhost') throw new Error('loopback only');
  const admin = new Pool({ connectionString: url, max: 1 });
  await admin.query(`DROP FUNCTION IF EXISTS public.fixture_slow_with_proconfig(); DROP ROLE IF EXISTS fixture_timeout_role;
    CREATE ROLE fixture_timeout_role LOGIN PASSWORD 'fixture' ;
    ALTER ROLE fixture_timeout_role SET statement_timeout = '1s';
    CREATE FUNCTION public.fixture_slow_with_proconfig() RETURNS int LANGUAGE sql SET statement_timeout = '30s' AS 'SELECT 1 FROM pg_sleep(2)';
    GRANT USAGE ON SCHEMA public TO fixture_timeout_role;
    GRANT EXECUTE ON FUNCTION public.fixture_slow_with_proconfig() TO fixture_timeout_role;`);
  const u = new URL(url); u.username = 'fixture_timeout_role'; u.password = 'fixture';
  const pool = new Pool({ connectionString: u.toString(), max: 1 }); // max 1: every call reuses the same backend
  const connect = () => pool.connect();
  try {
    assert.equal((await pool.query('SHOW statement_timeout')).rows[0].statement_timeout, '1s');
    const t0 = Date.now();
    const rows = await queryWithCallerTimeout<{ ok: number }>('SELECT 1 AS ok FROM pg_sleep(2)', 5, connect);
    assert.equal(rows[0].ok, 1);
    assert.ok(Date.now() - t0 >= 2000, 'the 2 s statement ran to completion under the 5 s caller timeout');
    assert.equal((await pool.query('SHOW statement_timeout')).rows[0].statement_timeout, '1s', 'same connection is back to the role default after COMMIT');
    await assert.rejects(() => pool.query('SELECT pg_sleep(1.5)'), (e: { code?: string }) => e.code === '57014', 'other queries keep the role limit');
    // pool.query destroys a client that errored (node-pg), so the backend identity is taken only now.
    const pid1 = (await pool.query('SELECT pg_backend_pid() AS p')).rows[0].p;
    await assert.rejects(() => queryWithCallerTimeout('SELECT pg_sleep(3)', 2, connect), (e: { code?: string }) => e.code === '57014', 'longer than the caller timeout still fails');
    const pid2 = (await pool.query('SELECT pg_backend_pid() AS p, 1 AS alive')).rows[0];
    assert.equal(pid2.alive, 1, 'the connection is usable after a timed-out caller transaction');
    assert.equal(pid2.p, pid1, 'it was the same backend throughout');
    await assert.rejects(() => pool.query('SELECT public.fixture_slow_with_proconfig()'), (e: { code?: string }) => e.code === '57014', 'a function-level SET does not extend the caller timer (2026-10-02 finding)');
    console.log('  disposable DB: 2 s statement passed under a 1 s role default; the next query was back at 1 s; over-budget statements still fail; proconfig is a no-op');
  } finally {
    await pool.end();
    await admin.query('DROP FUNCTION IF EXISTS public.fixture_slow_with_proconfig(); DROP OWNED BY fixture_timeout_role; DROP ROLE IF EXISTS fixture_timeout_role');
    await admin.end();
  }
}

(async () => {
  const url = process.env.MCP_PHASE1_DISPOSABLE_PG_URL;
  if (url) await db(url); else console.log('  disposable database: SKIPPED (set MCP_PHASE1_DISPOSABLE_PG_URL)');
  console.log('Caller-timeout contract: passed');
})().catch((e) => { console.error(e); process.exitCode = 1; });
