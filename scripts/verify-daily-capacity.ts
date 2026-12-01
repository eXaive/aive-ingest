// Daily capacity accounting (lib/broadcast/dailyCapacity.ts): the EXACT production SQL is executed against fixture
// rows. Every case runs inside BEGIN TRANSACTION READ ONLY with search_path = pg_catalog, and the four tables are
// shadowed by CTEs, so the queries cannot read or write a real table: an unshadowed reference fails to resolve.
// Needs any PostgreSQL in CAPACITY_TEST_DATABASE_URL (no schema required). Part 1 (static) needs no database.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import path from 'node:path';
import { Client } from 'pg';
import { ACCOUNT_DAY_CAPACITY_SQL, TOPIC_FORMAT_COUNTS_SQL, postingCountsToday } from '../lib/broadcast/dailyCapacity';

const src = (f: string) => readFileSync(path.join(__dirname, '..', f), 'utf8').replace(/\r\n/g, '\n');

/** The pre-fix query, kept verbatim to prove the fixtures reproduce the observed failure. */
export const LEGACY_CAPACITY_SQL = `SELECT count(*)::int AS n FROM (
       SELECT 'job:' || j.id::text AS capacity_key FROM broadcast_job_accounts ja
       JOIN broadcast_jobs j ON j.id = ja.job_id WHERE ja.account_id = $1
       AND j.created_at >= date_trunc('day', now() AT TIME ZONE 'UTC') AND j.status IN ('posted','pending_api')
       UNION SELECT 'attempt:' || a.id::text FROM broadcast_publication_attempts a
       WHERE a.account_id = $1 AND ((a.capacity_day = (now() AT TIME ZONE 'UTC')::date
       AND a.state IN ('reserved','confirmed_published')) OR a.state IN ('submitting','provider_accepted','confirmation_pending','outcome_unknown'))
       AND NOT EXISTS (SELECT 1 FROM broadcast_jobs j WHERE j.id=a.job_id AND j.created_at >= date_trunc('day', now() AT TIME ZONE 'UTC') AND j.status IN ('posted','pending_api'))
     ) capacity`;
/** The first proposal (skip attempts whose job was created before today), kept to show why it was rejected. */
const JOB_DATE_FILTER_SQL = LEGACY_CAPACITY_SQL.replace(
  `AND j.status IN ('posted','pending_api'))\n     ) capacity`,
  `AND j.status IN ('posted','pending_api'))\n       AND NOT EXISTS (SELECT 1 FROM broadcast_jobs j WHERE j.id=a.job_id AND j.created_at < date_trunc('day', now() AT TIME ZONE 'UTC'))\n     ) capacity`);
assert.notEqual(JOB_DATE_FILTER_SQL, LEGACY_CAPACITY_SQL);

const A = '09726d10-857d-468f-8e01-b70361c17fa1', OTHER = 'bd7d3219-0d23-4523-9f07-7b8bd4e55e74';
type Job = { id: string; created_at: string; status?: string; account_id?: string };
type Att = { id: string; state: string; created_at: string; accepted_at?: string | null; submitted_at?: string | null;
  confirmed_at?: string | null; capacity_day?: string; job_id?: string | null; account_id?: string; source_id?: string; purpose?: string };
type Topic = { id: string; used_at?: string | null; card_posted_at?: string | null };
export type Fixture = { jobs?: Job[]; attempts?: Att[]; topics?: Topic[] };
let seq = 0; const uid = () => `00000000-0000-4000-8000-${String(++seq).padStart(12, '0')}`;

/** capacity_day as the hosted functions write it: claim day, reset to the confirmation day by confirm. */
const capDay = (a: Att) => a.capacity_day ?? (a.confirmed_at ?? a.created_at).slice(0, 10);

/** Executes one SELECT with positional parameters and returns its rows (pg, or any read-only executor). */
export type Exec = (sql: string, params: unknown[]) => Promise<Record<string, unknown>[]>;

export async function run(db: Exec, sql: string, f: Fixture, asOf: string): Promise<Record<string, number>> {
  const jobs = (f.jobs ?? []).map(j => ({ id: j.id, created_at: j.created_at, status: j.status ?? 'posted' }));
  const links = (f.jobs ?? []).map(j => ({ job_id: j.id, account_id: j.account_id ?? A }));
  const attempts = (f.attempts ?? []).map(a => ({ id: a.id, account_id: a.account_id ?? A, state: a.state, created_at: a.created_at,
    accepted_at: a.accepted_at ?? null, submitted_at: a.submitted_at ?? a.accepted_at ?? null, confirmed_at: a.confirmed_at ?? null,
    capacity_day: capDay(a), job_id: a.job_id ?? null, source_kind: 'broadcast_topic', source_id: a.source_id ?? uid(), purpose: a.purpose ?? 'intro' }));
  const topics = (f.topics ?? []).map(t => ({ id: t.id, used_at: t.used_at ?? null, card_posted_at: t.card_posted_at ?? null }));
  // The legacy SQL reads now(); pin the transaction clock is impossible, so it is rewritten to the same as-of value.
  const body = sql.includes('$2::timestamptz') ? sql : sql.replaceAll('now()', '$2::timestamptz');
  const wrapped = `WITH
  broadcast_jobs AS (SELECT * FROM jsonb_to_recordset($3::jsonb) AS t(id uuid, created_at timestamptz, status text)),
  broadcast_job_accounts AS (SELECT * FROM jsonb_to_recordset($4::jsonb) AS t(job_id uuid, account_id uuid)),
  broadcast_publication_attempts AS (SELECT * FROM jsonb_to_recordset($5::jsonb) AS t(id uuid, account_id uuid, state text,
    created_at timestamptz, accepted_at timestamptz, submitted_at timestamptz, confirmed_at timestamptz, capacity_day date,
    job_id uuid, source_kind text, source_id text, purpose text)),
  broadcast_topic_queue AS (SELECT * FROM jsonb_to_recordset($6::jsonb) AS t(id uuid, used_at timestamptz, card_posted_at timestamptz))
SELECT * FROM (${body}) result`;
  const rows = await db(wrapped, [A, asOf, JSON.stringify(jobs), JSON.stringify(links), JSON.stringify(attempts), JSON.stringify(topics)]);
  return Object.fromEntries(Object.entries(rows[0]).map(([k, v]) => [k, Number(v)]));
}

async function main() {
  staticChecks();
  const url = process.env.CAPACITY_TEST_DATABASE_URL;
  if (!url) { console.error('CAPACITY_TEST_DATABASE_URL is not set: SQL cases NOT run'); process.exit(2); }
  // Intended for a disposable local PostgreSQL (no TLS); any PostgreSQL works because no table is ever touched.
  const db = new Client({ connectionString: url, statement_timeout: 15000 });
  await db.connect();
  try {
    await db.query('BEGIN TRANSACTION READ ONLY');
    await db.query('SET LOCAL search_path TO pg_catalog');
    await db.query('SAVEPOINT unreachable');
    await assert.rejects(db.query('SELECT 1 FROM broadcast_jobs'), /does not exist/, 'real tables are unreachable');
    await db.query('ROLLBACK TO SAVEPOINT unreachable');
    assert.equal((await db.query('SHOW transaction_read_only')).rows[0].transaction_read_only, 'on');
    await runSqlCases((s, p) => db.query(s, p).then(r => r.rows));
    await db.query('ROLLBACK');
  } finally { await db.end(); }
}

function staticChecks() {
  // 1. Static: both workers use the one shared query; no inline capacity SQL is left behind.
  for (const f of ['workers/broadcast-daily-post.ts', 'workers/broadcast-text-card.ts']) {
    const s = src(f);
    assert.match(s, /import \{ postingCountsToday \} from '\.\.\/lib\/broadcast\/dailyCapacity';/, f);
    assert.match(s, /postingCountsToday\(q, MISTER_MCP_A2A\)/, f);
    assert.doesNotMatch(s, /capacity_day|broadcast_job_accounts/, f + ': no inline capacity query remains');
    assert.match(s, /const MAX_POSTS_PER_DAY = 3;/, f + ': ceiling unchanged');
    assert.match(s, /dailyCap: MAX_POSTS_PER_DAY \}\);/, f + ': database reservation cap unchanged');
  }
  assert.match(src('workers/broadcast-text-card.ts'), /const MAX_CARDS_PER_DAY = 2;/);
  console.log('PASS static: both workers share one capacity query; ceiling 3, card cap 2 and the reservation cap are unchanged');
}

export async function runSqlCases(db: Exec) {
  {
    const captured: unknown[][] = [];
    const counts = await postingCountsToday((async (_t: string, p?: unknown[]) => { captured.push(p ?? []); return [{ n: 2, videos: 1, cards: 1 }]; }) as never, A);
    assert.deepEqual(counts, { total: 2, videos: 1, cards: 1 });
    assert.deepEqual(captured, [[A, null], [A, null]], 'production passes as-of = null (database now())');
  }
  {
    const cap = (f: Fixture, at: string, sql = ACCOUNT_DAY_CAPACITY_SQL) => run(db, sql, f, at).then(r => r.n);
    const fmt = (f: Fixture, at: string) => run(db, TOPIC_FORMAT_COUNTS_SQL, f, at);
    const AT = '2026-11-29T21:29:00Z';

    // 2. Same-day publication and confirmation: counted once (job + its own attempt).
    { const j = uid(); const f = { jobs: [{ id: j, created_at: '2026-11-29T18:32:59Z' }],
        attempts: [{ id: uid(), state: 'confirmed_published', created_at: '2026-11-29T18:32:38Z', accepted_at: '2026-11-29T18:32:59Z', confirmed_at: '2026-11-29T18:33:40Z', job_id: j }] };
      assert.equal(await cap(f, AT), 1); assert.equal(await cap(f, AT, LEGACY_CAPACITY_SQL), 1); }
    console.log('PASS same-day publication + confirmation: counted once');

    // 3. Previous-day publication confirmed after midnight: belongs to yesterday only.
    { const j = uid(); const f = { jobs: [{ id: j, created_at: '2026-11-28T20:52:43Z' }],
        attempts: [{ id: uid(), state: 'confirmed_published', created_at: '2026-11-28T20:52:43Z', accepted_at: '2026-11-28T20:52:44Z', confirmed_at: '2026-11-29T00:48:15Z', job_id: j }] };
      assert.equal(await cap(f, AT, LEGACY_CAPACITY_SQL), 1, 'legacy: counted again today (the bug)');
      assert.equal(await cap(f, AT), 0, 'fixed: not counted today');
      assert.equal(await cap(f, '2026-11-28T23:00:00Z'), 1, 'still counted on its own day'); }
    console.log('PASS previous-day publication confirmed after midnight: counted on its own day only');

    // 4. Previous-day job genuinely published today (job row from yesterday, provider hand-off today).
    { const j = uid(); const f = { jobs: [{ id: j, created_at: '2026-11-28T23:58:00Z' }],
        attempts: [{ id: uid(), state: 'confirmed_published', created_at: '2026-11-28T23:57:00Z', accepted_at: '2026-11-29T00:10:00Z', confirmed_at: '2026-11-29T00:12:00Z', capacity_day: '2026-11-29', job_id: j }] };
      assert.equal(await cap(f, AT), 1, 'fixed: counted today');
      assert.equal(await cap(f, AT, JOB_DATE_FILTER_SQL), 0, 'the job-created-date filter would have dropped it (rejected)');
      assert.equal(await cap(f, AT, LEGACY_CAPACITY_SQL), 1); }
    console.log('PASS previous-day job published today: still counted today (the plain job-date filter would miss it)');

    // 5. Delayed and pending publications: in flight counts every day until resolved; reservations by their day.
    { const f = { attempts: [
        { id: uid(), state: 'confirmation_pending', created_at: '2026-11-28T22:00:00Z', accepted_at: '2026-11-28T22:00:05Z', capacity_day: '2026-11-28' },
        { id: uid(), state: 'outcome_unknown', created_at: '2026-11-26T10:00:00Z', capacity_day: '2026-11-26' },
        { id: uid(), state: 'provider_accepted', created_at: '2026-11-29T20:00:00Z', accepted_at: '2026-11-29T20:00:01Z', capacity_day: '2026-11-29' },
        { id: uid(), state: 'submitting', created_at: '2026-11-29T21:00:00Z', capacity_day: '2026-11-29' },
        { id: uid(), state: 'reserved', created_at: '2026-11-29T21:10:00Z', capacity_day: '2026-11-29' },
        { id: uid(), state: 'reserved', created_at: '2026-11-28T21:10:00Z', capacity_day: '2026-11-28' },
        { id: uid(), state: 'provider_failed', created_at: '2026-11-29T09:00:00Z', capacity_day: '2026-11-29' },
        { id: uid(), state: 'simulated', created_at: '2026-11-29T09:00:00Z', capacity_day: '2026-11-29' } ] };
      assert.equal(await cap(f, AT), 5); assert.equal(await cap(f, AT, LEGACY_CAPACITY_SQL), 5); }
    console.log('PASS delayed/pending: 4 in-flight + 1 today reservation count; yesterday reservation, failed, simulated do not');

    // 6. Duplicate attempts and other accounts.
    { const j = uid(); const f = { jobs: [{ id: j, created_at: '2026-11-29T18:00:00Z' }, { id: uid(), created_at: '2026-11-29T18:00:00Z', account_id: OTHER }],
        attempts: [
          { id: uid(), state: 'provider_failed', created_at: '2026-11-29T17:00:00Z', job_id: j },
          { id: uid(), state: 'confirmed_published', created_at: '2026-11-29T17:59:00Z', accepted_at: '2026-11-29T18:00:00Z', confirmed_at: '2026-11-29T18:01:00Z', job_id: j },
          { id: uid(), state: 'confirmation_pending', created_at: '2026-11-29T18:00:00Z', accepted_at: '2026-11-29T18:00:00Z', job_id: j },
          { id: uid(), state: 'confirmed_published', created_at: '2026-11-29T10:00:00Z', accepted_at: '2026-11-29T10:00:00Z', confirmed_at: '2026-11-29T10:01:00Z', account_id: OTHER } ] };
      assert.equal(await cap(f, AT), 1); assert.equal(await cap(f, AT, LEGACY_CAPACITY_SQL), 1); }
    console.log('PASS duplicates: one job with several attempts counts once; another account never counts');

    // 7. Ceiling: three genuine posts today still reach the ceiling; two do not.
    { const mk = (t: string) => { const j = uid(); return { job: { id: j, created_at: t }, att: { id: uid(), state: 'confirmed_published', created_at: t, accepted_at: t, confirmed_at: t, job_id: j } }; };
      const p = ['2026-11-29T10:05:00Z', '2026-11-29T14:05:00Z', '2026-11-29T18:05:00Z'].map(mk);
      assert.equal(await cap({ jobs: p.map(x => x.job), attempts: p.map(x => x.att) }, AT), 3, 'at the ceiling');
      assert.equal(await cap({ jobs: p.slice(0, 2).map(x => x.job), attempts: p.slice(0, 2).map(x => x.att) }, AT), 2, 'below the ceiling');
      // An in-flight attempt plus two posts also reaches it: an unresolved post is never ignored.
      assert.equal(await cap({ jobs: p.slice(0, 2).map(x => x.job), attempts: [...p.slice(0, 2).map(x => x.att), { id: uid(), state: 'confirmation_pending', created_at: '2026-11-28T23:50:00Z', accepted_at: '2026-11-28T23:50:00Z' }] }, AT), 3); }
    console.log('PASS ceiling: 3 genuine posts (or 2 + one unresolved) still stop the run');

    // 8. Queue markers: a late confirmation's marker is not today's video/card; a genuine or hand-set one is.
    { const late = uid(), fresh = uid(), manual = uid(), card = uid();
      const f = { topics: [{ id: late, used_at: '2026-11-29T00:20:00Z' }, { id: fresh, used_at: '2026-11-29T21:00:00Z' }, { id: manual, used_at: '2026-11-29T12:00:00Z' }, { id: card, card_posted_at: '2026-11-29T03:09:00Z' }],
        attempts: [
          { id: uid(), state: 'confirmed_published', purpose: 'daily-video', source_id: late, created_at: '2026-11-28T23:10:00Z', accepted_at: '2026-11-28T23:12:00Z', confirmed_at: '2026-11-29T00:20:00Z' },
          { id: uid(), state: 'confirmed_published', purpose: 'daily-video', source_id: fresh, created_at: '2026-11-29T20:58:00Z', accepted_at: '2026-11-29T20:59:00Z', confirmed_at: '2026-11-29T21:00:00Z' },
          { id: uid(), state: 'confirmed_published', purpose: 'text-card', source_id: card, created_at: '2026-11-28T20:30:00Z', accepted_at: '2026-11-28T20:30:00Z', confirmed_at: '2026-11-29T03:09:00Z' } ] };
      assert.deepEqual(await fmt(f, AT), { videos: 2, cards: 0 }); }
    console.log('PASS markers: late-confirmed video/card markers are not today; genuine and hand-triggered markers are');

    // 9. The observed failure, exact production timestamps (Daily Post runs 2026-11-25 .. 11-29).
    const observed: { run: string; legacy: number; fixed: number; f: Fixture }[] = [];
    const day = (card: [string, string], intro: [string, string, string] | null, carried: [string, string, string][]): Fixture => {
      const jobs: Job[] = [], attempts: Att[] = [];
      const add = (created: string, accepted: string, confirmed: string) => { const j = uid(); jobs.push({ id: j, created_at: created }); attempts.push({ id: uid(), state: 'confirmed_published', created_at: created, accepted_at: accepted, confirmed_at: confirmed, job_id: j }); };
      add(card[0], card[0], card[1]); if (intro) add(intro[0], intro[1], intro[2]); for (const c of carried) add(...c); return { jobs, attempts };
    };
    observed.push({ run: '2026-11-25T22:51:03Z', legacy: 3, fixed: 1, f: day(['2026-11-25T19:46:53Z', '2026-11-25T19:47:30Z'], null,
      [['2026-11-24T20:30:19Z', '2026-11-24T20:30:25Z', '2026-11-25T03:09:00Z'], ['2026-11-24T21:08:18Z', '2026-11-24T21:08:18Z', '2026-11-25T03:09:00Z']]) });
    observed.push({ run: '2026-11-27T22:23:53Z', legacy: 3, fixed: 2, f: day(['2026-11-27T19:21:46Z', '2026-11-27T19:22:40Z'], ['2026-11-27T21:09:42Z', '2026-11-27T21:09:42Z', '2026-11-28T02:08:00Z'], [['2026-11-26T19:33:50Z', '2026-11-26T19:33:50Z', '2026-11-27T00:46:00Z']]) });
    observed.push({ run: '2026-11-28T21:26:26Z', legacy: 3, fixed: 2, f: day(['2026-11-28T17:58:17Z', '2026-11-28T17:59:00Z'], ['2026-11-28T20:52:43Z', '2026-11-28T20:52:43Z', '2026-11-29T00:48:00Z'], [['2026-11-27T21:09:42Z', '2026-11-27T21:09:42Z', '2026-11-28T02:08:00Z']]) });
    observed.push({ run: '2026-11-29T21:29:11Z', legacy: 3, fixed: 2, f: day(['2026-11-29T18:32:38Z', '2026-11-29T18:33:20Z'], ['2026-11-29T19:11:23Z', '2026-11-29T19:11:23Z', '2026-11-30T00:43:00Z'], [['2026-11-28T20:52:43Z', '2026-11-28T20:52:43Z', '2026-11-29T00:48:00Z']]) });
    for (const o of observed) {
      // Confirmations in the future of the run are not yet confirmed at the run: those attempts were in flight.
      const asOf = (o.f.attempts ?? []).map(a => a.confirmed_at && a.confirmed_at > o.run ? { ...a, state: 'confirmation_pending', confirmed_at: null, capacity_day: a.created_at.slice(0, 10) } : a);
      const f = { ...o.f, attempts: asOf };
      assert.equal(await cap(f, o.run, LEGACY_CAPACITY_SQL), o.legacy, o.run + ' legacy reproduces the logged total_jobs=3');
      assert.equal(await cap(f, o.run), o.fixed, o.run + ' fixed');
      assert.ok(o.fixed < 3, o.run + ': the video would have been allowed');
    }
    console.log('PASS Nov 25/27/28/29 runs: legacy reproduces the logged total_jobs=3 (stand down); fixed gives 1-2 (video allowed)');
  }
}
if (require.main === module) main().catch(e => { console.error(e); process.exit(1); });
