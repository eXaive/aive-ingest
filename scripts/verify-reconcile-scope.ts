// The generic (TikTok-era) reconciler must never process kids YouTube distribution attempts, and polls Blotato only for
// Blotato attempts: AIVE's direct Bluesky attempts (intent `article-announcement:<article>:bluesky:did:...`, at:// record
// URI) are never selected. The candidate query runs as the scoped aive_ingest role, which may read only
// broadcast_publication_attempts, so it must reference no other table (in particular not broadcast_accounts).
// Pure by default; with RECONCILE_SCOPE_TEST_DATABASE_URL (loopback only) it also proves the predicate in PostgreSQL.
// The full fixture matrix (every platform, mutation check, old-vs-new query, aive_ingest privileges reproduced from the
// hosted chain) runs in scripts/verify-reconcile-provider-scope.ts.
import assert from 'node:assert/strict';
import { Pool } from 'pg';
import { RECONCILE_CANDIDATES_SQL, isBlotatoSubmissionId } from '../workers/reconcile-broadcast-publications';

async function main() {
  assert.match(RECONCILE_CANDIDATES_SQL, /and not \(source_kind='broadcast_content_media' and purpose='editorial-video'\)/);
  assert.match(RECONCILE_CANDIDATES_SQL, /state in \('provider_accepted','confirmation_pending'\)/);
  assert.ok(RECONCILE_CANDIDATES_SQL.includes("provider_submission_id ~ '^[A-Za-z0-9_-]{1,200}$'"), 'Blotato-shaped submission ids only');
  assert.ok(RECONCILE_CANDIDATES_SQL.includes("and not (source_kind='autopilot_article' and intent_key like 'article-announcement:%:bluesky:did:%')"), 'direct Bluesky attempts excluded by their immutable intent key');
  // aive_ingest holds no privilege on broadcast_accounts (hosted schema): any reference there fails every hourly run.
  assert.deepEqual([...RECONCILE_CANDIDATES_SQL.matchAll(/\b(?:from|join)\s+([a-z_.]+)/gi)].map((m) => m[1]), ['broadcast_publication_attempts'], 'reads broadcast_publication_attempts only');
  assert.ok(!/broadcast_accounts/.test(RECONCILE_CANDIDATES_SQL), 'no broadcast_accounts reference');
  assert.ok(!/\bupdate\b|\bdelete\b|\binsert\b/i.test(RECONCILE_CANDIDATES_SQL), 'the candidate query only reads');
  for (const id of ['76777274', 'a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d', 'sub_ok-1']) assert.equal(isBlotatoSubmissionId(id), true, id);
  for (const id of ['at://did:plc:5nwozxgmah3joiptlcmcuavs/app.bsky.feed.post/3m5abcdefghij', '', ' ', 'a b', 'x/y', '../x', 'x'.repeat(201), null, undefined, 42])
    assert.equal(isBlotatoSubmissionId(id), false, String(id));
  const url = process.env.RECONCILE_SCOPE_TEST_DATABASE_URL;
  if (url) {
    if (!/@(127\.0\.0\.1|localhost):\d+\//.test(url)) throw new Error('refusing non-loopback RECONCILE_SCOPE_TEST_DATABASE_URL');
    const pool = new Pool({ connectionString: url });
    try {
      await pool.query(`create temporary table broadcast_publication_attempts(id text, intent_key text, provider_submission_id text, state text, source_kind text, purpose text, last_confirmation_at timestamptz, created_at timestamptz default now())`);
      await pool.query(`insert into broadcast_publication_attempts(id,intent_key,provider_submission_id,state,source_kind,purpose) values
        ('tiktok-quiz','quiz:1','s1','provider_accepted','quiz_question','quiz-card'),('tiktok-text','topic:1','s2','confirmation_pending','broadcast_topic','text-card'),
        ('tiktok-daily','topic:2','s3','provider_accepted','broadcast_topic','daily-video'),('kids-youtube','media:1','s4','provider_accepted','broadcast_content_media','editorial-video'),
        ('kids-pending','media:2','s5','confirmation_pending','broadcast_content_media','editorial-video'),('done','quiz:2','s6','confirmed_published','quiz_question','quiz-card'),
        ('bluesky-direct','article-announcement:a1:bluesky:did:plc:5nwozxgmah3joiptlcmcuavs','at://did:plc:5nwozxgmah3joiptlcmcuavs/app.bsky.feed.post/3m5abcdefghij','provider_accepted','autopilot_article','article-announcement'),
        ('bluesky-direct-blotato-shaped','article-announcement:a2:bluesky:did:plc:5nwozxgmah3joiptlcmcuavs','abc','provider_accepted','autopilot_article','article-announcement')`);
      const ids = (await pool.query(RECONCILE_CANDIDATES_SQL)).rows.map(r => r.id).sort();
      assert.deepEqual(ids, ['tiktok-daily', 'tiktok-quiz', 'tiktok-text']);
      console.log('PASS reconcile scope (PostgreSQL): TikTok quiz/text/daily attempts reconciled; kids editorial-video and direct Bluesky attempts excluded');
    } finally { await pool.end(); }
  }
  console.log('PASS reconcile scope: excludes kids editorial-video and direct Bluesky attempts; Blotato-shaped submission ids only; reads broadcast_publication_attempts only');
}
main().catch(e => { console.error(e); process.exit(1); });
