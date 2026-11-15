// Provider scope of the hourly Blotato reconciler (workers/reconcile-broadcast-publications.ts).
// AIVE also publishes directly to Bluesky (no Blotato): those attempts live in the same broadcast_publication_attempts
// table with a did:plc account and an at:// record URI. They must never reach Blotato's status API, and the Blotato
// reconciler must never fail, confirm, delete or otherwise touch them; AIVE reconciles them read-only itself.
//   1. main() with a faked database and fetch: non-Blotato identifiers are skipped at the client boundary (no fetch, no write).
//   2. PostgreSQL (disposable Docker container, --network none, --pull=never, tmpfs): the real candidate query against a
//      fixture matrix of every platform; the previous query (origin/main f26dfbe) is run alongside to show the defect;
//      the table is byte-identical before and after. Skipped (stated) when Docker or the postgres:17-alpine image is absent.
//   3. Role-permission regression: the candidate query runs AS aive_ingest with the privileges and row security the
//      hosted schema actually grants it (reproduced from the full 113-version hosted migration chain, 2026-11-14): it must
//      succeed and select exactly the Blotato rows. The rejected broadcast_accounts ownership lookup must FAIL under the
//      same role (proves the fixture reproduces the hosted denial).
// Offline: nothing connects to Blotato, Bluesky or any hosted database.
import assert from 'node:assert/strict';
import cp from 'node:child_process';
import crypto from 'node:crypto';

// ---- 1. main(): client-boundary guard ------------------------------------------------------------------------------
const writes: { text: string; params?: unknown[] }[] = [];
let candidates: { id: string; provider_submission_id: string }[] = [];
const dbPath = require.resolve('../lib/ingest/db');
require.cache[dbPath] = { id: dbPath, filename: dbPath, loaded: true, exports: {
  q: async (text: string, params?: unknown[]) => {
    if (/from broadcast_publication_attempts where state in/.test(text)) return candidates;
    if (/count\(\*\)::int as n/.test(text)) return [];
    writes.push({ text, params }); return [];
  },
  endIngestPool: async () => {},
} } as unknown as NodeModule;

const BSKY_DID = 'did:plc:5nwozxgmah3joiptlcmcuavs';
const AT = (rkey: string) => `at://${BSKY_DID}/app.bsky.feed.post/${rkey}`;

async function clientBoundary() {
  process.env.BLOTATO_API_KEY = 'offline-test-key';
  const fetched: string[] = [];
  const status: Record<string, string> = { li_sub_1: 'published', '76777274': 'published', 'x-sub-2': 'failed' };
  globalThis.fetch = (async (url: string) => {
    fetched.push(String(url));
    const id = decodeURIComponent(String(url).split('/v2/posts/')[1] ?? '');
    return new Response(JSON.stringify({ status: status[id] ?? 'published', publicUrl: 'https://www.linkedin.com/feed/update/urn:li:ugcPost:1' }), { status: 200 });
  }) as typeof fetch;
  const { main } = require('../workers/reconcile-broadcast-publications') as typeof import('../workers/reconcile-broadcast-publications');
  // Simulates a scope regression: the query hands back direct-Bluesky and malformed rows next to real Blotato rows.
  candidates = [
    { id: 'li-accepted', provider_submission_id: 'li_sub_1' }, { id: 'bs-accepted', provider_submission_id: AT('3m5abcdefghij') },
    { id: 'tt-quiz', provider_submission_id: '76777274' }, { id: 'malformed-space', provider_submission_id: 'a b' },
    { id: 'malformed-slash', provider_submission_id: '../v2/users/me' }, { id: 'x-failed', provider_submission_id: 'x-sub-2' },
  ];
  const log = console.log, logged: string[] = []; console.log = (...a: unknown[]) => { logged.push(a.join(' ')); };
  try { await main(); } finally { console.log = log; }
  assert.deepEqual(fetched.map((u) => u.replace(/^https:\/\/[^/]+/, '')), ['/v2/posts/li_sub_1', '/v2/posts/76777274', '/v2/posts/x-sub-2'], 'only Blotato ids reach Blotato');
  assert.ok(!fetched.some((u) => u.includes('at%3A') || u.includes('at://') || u.includes('did%3A')), 'no at:// URI or DID ever sent to Blotato');
  const touched = writes.map((w) => (w.params ?? [])[0]);
  for (const id of ['bs-accepted', 'malformed-space', 'malformed-slash']) {
    assert.ok(!touched.includes(id), `${id}: not failed, confirmed or otherwise written`);
    assert.ok(logged.some((l) => l.includes(`skipped attempt ${id}`)), `${id}: skip is logged`);
  }
  assert.ok(writes.some((w) => /confirm_broadcast_publication/.test(w.text) && (w.params as unknown[])[0] === 'li-accepted'), 'LinkedIn (Blotato) still confirmed');
  assert.ok(writes.some((w) => /confirm_broadcast_publication/.test(w.text) && (w.params as unknown[])[0] === 'tt-quiz'), 'TikTok (Blotato) still confirmed');
  assert.ok(writes.some((w) => /state='provider_failed'/.test(w.text) && (w.params as unknown[])[0] === 'x-failed'), 'X terminal failure handled exactly as before');
  assert.ok(!logged.some((l) => l.includes('at://')), 'record URIs are not logged');
  console.log('PASS client boundary: Blotato rows (LinkedIn, TikTok, X) reconciled as before; at:// and malformed ids skipped with no fetch and no write');
}

// ---- 2. PostgreSQL fixture matrix ---------------------------------------------------------------------------------
// Verbatim RECONCILE_CANDIDATES_SQL of origin/main f26dfbe (before this change).
const PREVIOUS_SQL = "select id,provider_submission_id from broadcast_publication_attempts where state in ('provider_accepted','confirmation_pending') and provider_submission_id is not null and not (source_kind='broadcast_content_media' and purpose='editorial-video') order by coalesce(last_confirmation_at,created_at) limit 25";

async function postgresMatrix() {
  const docker = (args: string[], input?: string) => cp.execFileSync('docker', args, { encoding: 'utf8', input, stdio: ['pipe', 'pipe', 'pipe'] });
  try { docker(['image', 'inspect', 'postgres:17-alpine']); } catch { console.log('SKIP PostgreSQL matrix: Docker or the local postgres:17-alpine image is unavailable (nothing is pulled)'); return; }
  const { RECONCILE_CANDIDATES_SQL } = require('../workers/reconcile-broadcast-publications') as typeof import('../workers/reconcile-broadcast-publications');
  const name = 'aive-reconcile-scope-' + crypto.randomBytes(4).toString('hex');
  docker(['run', '-d', '--rm', '--pull=never', '--network', 'none', '--tmpfs', '/var/lib/postgresql/data', '--name', name, '-e', 'POSTGRES_PASSWORD=disposable', 'postgres:17-alpine']);
  const psql = (sql: string) => docker(['exec', '-i', name, 'psql', '-U', 'postgres', '-v', 'ON_ERROR_STOP=1', '-qAt'], sql).trim();
  try {
    for (let i = 0; i < 80; i++) { try { docker(['exec', name, 'pg_isready', '-U', 'postgres']); psql('select 1'); break; } catch { await new Promise((r) => setTimeout(r, 500)); } }
    psql(`
      create table broadcast_accounts (id uuid primary key default gen_random_uuid(), platform text not null, handle text not null, account_id text not null, status text not null default 'connected');
      create table broadcast_publication_attempts (id uuid primary key default gen_random_uuid(), label text unique not null,
        account_id uuid not null references broadcast_accounts(id) on delete restrict, intent_key text not null, state text not null, provider_submission_id text,
        source_kind text not null, purpose text not null, last_confirmation_at timestamptz, created_at timestamptz not null default now(), updated_at timestamptz not null default now());
      insert into broadcast_accounts(platform,handle,account_id) values
        ('linkedin','OU1COMES page via owner','39607'),('twitter','Ou1comes','27813'),('instagram','ou1comes','79813'),('tiktok','mr.agent.infrastructure','58116'),
        ('youtube','Space Explorers Club','50668'),('bluesky','ou1comes.bsky.social','${BSKY_DID}'),('bluesky','hypothetical Blotato-connected Bluesky','99001');`);
    const acct = (account: string) => `(select id from broadcast_accounts where account_id='${account}')`;
    const rows: Array<[string, string, string, string | null, string, string]> = [
      // label, account, state, submission id, source_kind, purpose
      ['li-announcement', '39607', 'provider_accepted', 'li_sub_1', 'autopilot_article', 'article-announcement'],
      ['li-intro-pending', '39607', 'confirmation_pending', 'abc123', 'broadcast_intro', 'intro-distribution'],
      ['x-automatic', '27813', 'provider_accepted', 'x-sub-2', 'broadcast_automatic', 'automatic-distribution'],
      ['ig-automatic-pending', '79813', 'confirmation_pending', 'a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d', 'broadcast_automatic', 'automatic-distribution'],
      ['tt-quiz', '58116', 'provider_accepted', '76777274', 'quiz_question', 'quiz-card'],
      ['tt-daily-pending', '58116', 'confirmation_pending', '76777275', 'broadcast_topic', 'daily-video'],
      ['bluesky-via-blotato', '99001', 'provider_accepted', 'bsky_blotato_1', 'autopilot_article', 'article-announcement'],
      ['kids-youtube', '50668', 'provider_accepted', 's4', 'broadcast_content_media', 'editorial-video'],
      ['bs-direct-accepted', BSKY_DID, 'provider_accepted', AT('3m5abcdefghij'), 'autopilot_article', 'article-announcement'],
      ['bs-direct-pending', BSKY_DID, 'confirmation_pending', AT('3m5abcdefghik'), 'autopilot_article', 'article-announcement'],
      ['bs-direct-unknown', BSKY_DID, 'outcome_unknown', null, 'autopilot_article', 'article-announcement'],
      ['bs-direct-blotato-shaped-id', BSKY_DID, 'provider_accepted', 'abc', 'autopilot_article', 'article-announcement'],
      ['blotato-account-at-uri', '58116', 'provider_accepted', AT('3m5zzzzzzzzzz'), 'quiz_question', 'quiz-card'],
      ['blotato-malformed-space', '58116', 'confirmation_pending', 'a b', 'quiz_question', 'quiz-card'],
      ['blotato-malformed-slash', '27813', 'provider_accepted', '../v2/users/me', 'broadcast_automatic', 'automatic-distribution'],
      ['blotato-missing-id', '27813', 'provider_accepted', null, 'broadcast_automatic', 'automatic-distribution'],
      ['blotato-confirmed', '58116', 'confirmed_published', '76777276', 'quiz_question', 'quiz-card'],
      ['blotato-failed', '79813', 'provider_failed', '76777277', 'broadcast_automatic', 'automatic-distribution'],
    ];
    // Intent keys exactly as the AIVE app forms them (placementIntentKey): article-announcement:<article>:<platform>:<provider account>[...].
    const platformOf: Record<string, string> = { '39607': 'linkedin', '27813': 'twitter', '79813': 'instagram', '58116': 'tiktok', '50668': 'youtube', '99001': 'bluesky', [BSKY_DID]: 'bluesky' };
    const intentOf = (label: string, a: string, kind: string) => kind === 'autopilot_article'
      ? `article-announcement:${label}:${platformOf[a]}:${a}${platformOf[a] === 'linkedin' ? ':page:146756182' : ''}` : `${kind}:${label}`;
    psql(rows.map(([label, a, state, sub, kind, purpose]) => `insert into broadcast_publication_attempts(label,account_id,intent_key,state,provider_submission_id,source_kind,purpose) values ('${label}',${acct(a)},'${intentOf(label, a, kind)}','${state}',${sub === null ? 'null' : `'${sub}'`},'${kind}','${purpose}');`).join('\n'));
    const snapshot = () => psql(`select md5(string_agg(to_jsonb(a)::text, '|' order by label)) from broadcast_publication_attempts a`);
    const labels = (sql: string) => psql(`select coalesce(string_agg(label, ',' order by label), '') from broadcast_publication_attempts where id in (select id from (${sql}) c)`).split(',').filter(Boolean);
    const before = snapshot();
    const now = labels(RECONCILE_CANDIDATES_SQL), previous = labels(PREVIOUS_SQL);
    assert.equal(snapshot(), before, 'running the candidate queries changes nothing');
    assert.deepEqual(now, ['bluesky-via-blotato', 'ig-automatic-pending', 'li-announcement', 'li-intro-pending', 'tt-daily-pending', 'tt-quiz', 'x-automatic'],
      'eligible: LinkedIn, X, Instagram, TikTok (accepted and pending) and Bluesky only when posted through a Blotato account');
    for (const l of ['bs-direct-accepted', 'bs-direct-pending', 'bs-direct-unknown', 'bs-direct-blotato-shaped-id', 'kids-youtube', 'blotato-account-at-uri', 'blotato-malformed-space', 'blotato-malformed-slash', 'blotato-missing-id', 'blotato-confirmed', 'blotato-failed'])
      assert.ok(!now.includes(l), l + ' excluded');
    // The defect being fixed: the previous query selected direct Bluesky attempts (and malformed ids) for Blotato polling.
    for (const l of ['bs-direct-accepted', 'bs-direct-pending', 'blotato-account-at-uri', 'blotato-malformed-space']) assert.ok(previous.includes(l), 'previous query selected ' + l);
    assert.deepEqual(previous.filter((l) => !now.includes(l)).sort(), ['blotato-account-at-uri', 'blotato-malformed-slash', 'blotato-malformed-space', 'bs-direct-accepted', 'bs-direct-blotato-shaped-id', 'bs-direct-pending'],
      'the change removes only non-Blotato and malformed rows; every Blotato row the previous query selected is still selected');
    // ---- 3. role-permission regression: aive_ingest exactly as the hosted chain grants it ----------------------------
    // Reproduced from the full hosted chain (relacl, column privileges, pg_policies, role flags), 2026-11-14:
    //   broadcast_publication_attempts: RLS enabled; aive_ingest table-level SELECT, INSERT, UPDATE ("arw");
    //     policies "ingest read" SELECT USING (true), "ingest insert" INSERT WITH CHECK (true), "ingest update" UPDATE (true/true).
    //   broadcast_accounts: RLS enabled; NO privilege for aive_ingest (only postgres/anon/authenticated/service_role hold any).
    //   aive_ingest: NOSUPERUSER, NOBYPASSRLS, NOINHERIT, no role memberships (LOGIN via the pooler on hosted).
    psql(`create role aive_ingest nologin nosuperuser nobypassrls noinherit;
      alter table broadcast_publication_attempts enable row level security; alter table broadcast_accounts enable row level security;
      revoke all on broadcast_publication_attempts, broadcast_accounts from public;
      grant select, insert, update on broadcast_publication_attempts to aive_ingest;
      create policy "broadcast attempts: ingest read" on broadcast_publication_attempts for select to aive_ingest using (true);
      create policy "broadcast attempts: ingest insert" on broadcast_publication_attempts for insert to aive_ingest with check (true);
      create policy "broadcast attempts: ingest update" on broadcast_publication_attempts for update to aive_ingest using (true) with check (true);`);
    assert.equal(psql(`select has_table_privilege('aive_ingest','broadcast_accounts','SELECT')::text || '/' || has_table_privilege('aive_ingest','broadcast_publication_attempts','SELECT')::text`), 'false/true', 'hosted privilege shape reproduced');
    const asIngest = (sql: string) => psql(`set role aive_ingest; select coalesce(string_agg(c.id::text, ',' order by c.id), '') from (${sql}) c;`).split('\n').pop()!;
    const idsAsIngest = asIngest(RECONCILE_CANDIDATES_SQL).split(',').filter(Boolean);
    const labelsAsIngest = psql(`select coalesce(string_agg(label, ',' order by label), '') from broadcast_publication_attempts where id::text in (${idsAsIngest.map((i) => `'${i}'`).join(',') || "''"})`).split(',').filter(Boolean);
    assert.deepEqual(labelsAsIngest, now, 'as aive_ingest: the real candidate query succeeds and selects exactly the same Blotato rows');
    assert.ok(asIngest(PREVIOUS_SQL).length > 0, 'the production query also runs as aive_ingest');
    // (function replacement: a replacement *string* would treat "$'" as a special pattern)
    const OWNERSHIP_SQL = RECONCILE_CANDIDATES_SQL.replace(' order by', () => " and exists (select 1 from broadcast_accounts a where a.id=broadcast_publication_attempts.account_id and a.account_id ~ '^[0-9]{1,20}$') order by");
    let denied = ''; try { asIngest(OWNERSHIP_SQL); } catch (e) { denied = String((e as { stderr?: string }).stderr ?? (e as Error).message); }
    assert.match(denied, /permission denied for table broadcast_accounts/, 'the rejected ownership lookup fails as aive_ingest (hosted denial reproduced): ' + denied.slice(0, 200));
    console.log('PASS role permissions: candidate query runs as aive_ingest with the hosted privileges and selects the same rows; a broadcast_accounts lookup is denied');
    console.log(`PASS PostgreSQL matrix: ${now.length} Blotato attempts eligible (LinkedIn, X, Instagram, TikTok, Blotato Bluesky); direct Bluesky, kids, malformed, missing, confirmed and failed excluded; previous query selected ${previous.length - now.length} rows that are now excluded; table unchanged`);
  } finally { try { docker(['rm', '-f', name]); } catch { /* gone */ } }
}

(async () => { await clientBoundary(); await postgresMatrix(); console.log('verify-reconcile-provider-scope: PASS'); })()
  .catch((e) => { console.error(e); process.exit(1); });
