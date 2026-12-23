/**
 * Release-note capture + SLIM release-window contract (AP-1, 2026-12-23). Offline: a fake fetch, no database, no
 * internet. Run: npx tsx scripts/verify-protocol-watch-release-notes.ts
 */
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import type { CatalogueSource } from '../lib/protocolWatch/catalogue';
import { collectGithub, releaseWindowFor, type Observation } from '../lib/protocolWatch/collectors';
import { GITHUB_RATE_FLOOR, WatchHttp } from '../lib/protocolWatch/http';
import {
  captureAuthorization, parseRightsDecisions, RELEASE_BODY_CANDIDATES, RELEASE_NOTES_CAPTURE, RELEASE_NOTES_DECISIONS_SCHEMA,
  type ReleaseNotesDetail, type ReleaseNotesRightsDecision,
} from '../lib/protocolWatch/releaseNotes';
import { setSsrfTestPolicy } from '../lib/net/ssrfGuard';

let passed = 0;
const ok = (name: string) => { passed++; console.log(`  ✓ ${name}`); };
const sha = (s: string) => createHash('sha256').update(s, 'utf8').digest('hex');
setSsrfTestPolicy({ lookup: async () => ['140.82.112.6'] });

const AGUI: CatalogueSource = { sourceId: 'github:ag-ui-protocol/ag-ui', protocolId: 'ag-ui', method: 'GITHUB_REPOSITORY', target: 'ag-ui-protocol/ag-ui', gate: 'ALLOWED', freshnessHours: 48 } as CatalogueSource;
const SLIM: CatalogueSource = { sourceId: 'github:agntcy/slim', protocolId: 'slim', method: 'GITHUB_REPOSITORY', target: 'agntcy/slim', gate: 'ALLOWED', freshnessHours: 48 } as CatalogueSource;
const WEBMCP: CatalogueSource = { sourceId: 'github:webmachinelearning/webmcp', protocolId: 'webmcp', method: 'GITHUB_REPOSITORY', target: 'webmachinelearning/webmcp', gate: 'ALLOWED', freshnessHours: 48 } as CatalogueSource;
const NOW = '2026-12-24T07:35:12.000Z';

type Rel = { id: number; tag_name: string; name: string; published_at: string; html_url: string; body?: string | null; draft?: boolean };
const rel = (id: number, published: string, body: string | null = `notes for ${id}`): Rel => ({ id, tag_name: `v${id}`, name: `v${id}`, published_at: published, html_url: `https://github.com/x/y/releases/tag/v${id}`, body });
function harness(releasesByRepo: Record<string, Rel[]>) {
  const calls: string[] = [];
  const impl = (async (input: string) => {
    const url = new URL(input); calls.push(url.href);
    const m = url.pathname.match(/^\/repos\/([^/]+\/[^/]+)(\/releases|\/tags)?$/);
    if (!m) return new Response('nf', { status: 404 });
    const repo = m[1];
    const body = m[2] === '/releases' ? (releasesByRepo[repo] ?? []).slice(0, Number(url.searchParams.get('per_page') ?? 30))
      : m[2] === '/tags' ? (releasesByRepo[repo] ?? []).map((r) => ({ name: r.tag_name }))
        : { full_name: repo, archived: false, disabled: false, default_branch: 'main', license: { spdx_id: 'MIT' } };
    return new Response(JSON.stringify(body), { status: 200, headers: { 'content-type': 'application/json', 'x-ratelimit-remaining': '4000' } });
  }) as unknown as typeof fetch;
  return { calls, http: new WatchHttp(500, { fetchImpl: impl, sleep: async () => undefined, githubRateFloor: GITHUB_RATE_FLOOR }) };
}
const approved = (s: CatalogueSource, over: Partial<ReleaseNotesRightsDecision> = {}): ReleaseNotesRightsDecision => ({
  sourceId: s.sourceId, status: 'APPROVED', decidedBy: 'owner', decidedOn: '2026-12-23', expiresOn: '2027-01-06', approvalRef: 'owner AP-1 2026-12-23',
  basisUrl: 'https://example.invalid/basis', answers: 'reviewed', attribution: '(c) Example; MIT', grants: { COLLECT: true, RETAIN: true, INTERNAL_ANALYSIS: true }, ...over });
const only = (d: ReleaseNotesRightsDecision) => new Map([[d.sourceId, d]]);
const releasesOf = (obs: Observation[]) => obs.filter((o) => o.kind === 'RELEASE_PUBLISHED');
async function run(src: CatalogueSource, repoReleases: Rel[], previous: Record<string, unknown> | null, decisions: ReadonlyMap<string, ReleaseNotesRightsDecision>) {
  const h = harness({ [src.target]: repoReleases });
  const r = await collectGithub(src, h.http, previous, { decisions, now: () => NOW });
  assert.equal(r.outcome, 'SUCCESS');
  return { ...(r as Extract<typeof r, { outcome: 'SUCCESS' }>), calls: h.calls };
}
const prevStateOf = (rels: Rel[]) => ({ kind: 'github_repository', fullName: 'x', archived: false, releases: rels.map((r) => ({ id: r.id, tag: r.tag_name, name: r.name, prerelease: false, publishedAt: new Date(r.published_at).toISOString() })), tags: rels.map((r) => r.tag_name) });

async function main() {
  // 1. The committed decisions file: exactly AG-UI and SLIM approved; WebMCP absent; nothing rejected.
  const file = JSON.parse(readFileSync(join(__dirname, '..', 'config', 'release-notes-rights-decisions.json'), 'utf8'));
  const parsed = parseRightsDecisions(file);
  assert.equal(file.schema, RELEASE_NOTES_DECISIONS_SCHEMA);
  assert.deepEqual(parsed.rejected, []);
  assert.deepEqual([...parsed.decisions.keys()].sort(), [AGUI.sourceId, SLIM.sourceId].sort());
  assert.ok(!parsed.decisions.has(WEBMCP.sourceId), 'WebMCP is deferred: no entry');
  for (const d of parsed.decisions.values()) {
    assert.equal(d.status, 'APPROVED'); assert.equal(d.grants.COLLECT, true); assert.equal(d.grants.RETAIN, true);
    assert.deepEqual(Object.keys(d.grants).sort(), ['COLLECT', 'INTERNAL_ANALYSIS', 'RETAIN'], 'no redistribution, dataset or training grant is expressible');
    assert.ok(d.attribution.trim() && /^https:\/\//.test(d.basisUrl) && d.approvalRef.trim());
    assert.ok(captureAuthorization(d, d.sourceId, NOW).authorized);
    assert.equal(captureAuthorization(d, d.sourceId, '2027-01-07T00:00:00Z').authorized, false, 'the trial expires');
  }
  ok('committed decisions: AG-UI + SLIM approved for COLLECT/RETAIN/INTERNAL_ANALYSIS only, in date; WebMCP has no entry; trial expires');

  // 2. Candidate list mirrors the platform proposal: 20 candidates, the 3 excluded sources absent.
  assert.equal(RELEASE_BODY_CANDIDATES.size, 20);
  for (const x of ['github:modelcontextprotocol/modelcontextprotocol', 'github:modelcontextprotocol/registry', 'github:agntcy/slim-spec']) assert.ok(!RELEASE_BODY_CANDIDATES.has(x));
  ok('eligibility mirrors the platform proposal (20 candidates; MCP x2 and slim-spec excluded)');

  // 3. Approved: a new release carries the excerpt with attribution, retrieval time, hashes and truncation flag.
  const long = '## Packages Published\r\n' + '- change "quoted" line\r\n'.repeat(400);
  const prev = [rel(10, '2026-12-20T00:00:00Z')];
  const a = await run(AGUI, [rel(11, '2026-12-23T23:00:00Z', long), ...prev], prevStateOf(prev), only(approved(AGUI)));
  const n = releasesOf(a.observations)[0].detail.releaseNotes as ReleaseNotesDetail;
  assert.ok(n, 'captured');
  assert.equal(n.retrievedAt, NOW);
  assert.equal(n.truncated, true);
  assert.ok(n.excerptBytes <= RELEASE_NOTES_CAPTURE.excerptMaxBytes && n.fullBytes > n.excerptBytes);
  assert.equal(n.excerptSha256, sha(n.excerpt));
  assert.equal(n.fullSha256, sha(long.replace(/\r\n/g, '\n')));
  assert.deepEqual(n.attribution, { sourceId: AGUI.sourceId, repository: 'https://github.com/ag-ui-protocol/ag-ui', tag: 'v11', releaseUrl: 'https://github.com/ag-ui-protocol/ag-ui/releases/tag/v11', notice: '(c) Example; MIT' });
  assert.deepEqual(n.rightsDecision, { status: 'APPROVED', decidedOn: '2026-12-23', expiresOn: '2027-01-06', approvalRef: 'owner AP-1 2026-12-23', basisUrl: 'https://example.invalid/basis' });
  assert.ok(Buffer.byteLength(JSON.stringify(releasesOf(a.observations)[0].detail)) <= 8192);
  assert.ok(!JSON.stringify(a.state).includes('change \\"quoted\\"'), 'the body never enters snapshot state');
  ok('approved source: excerpt + attribution + retrievedAt + excerpt/full hashes + truncated; detail <= 8192; body not in state');

  // 4. Deferred, denied, expired, missing, wrong-source, excluded: the observation is exactly as before.
  const plain = { tag: 'v11', prerelease: false, baseline: false };
  for (const [label, decisions] of [
    ['no decision', new Map()], ['deferred', only(approved(AGUI, { status: 'DEFERRED' }))], ['denied', only(approved(AGUI, { status: 'DENIED' }))],
    ['expired', only(approved(AGUI, { expiresOn: '2026-12-23', decidedOn: '2026-12-01' }))], ['not yet effective', only(approved(AGUI, { decidedOn: '2026-12-25' }))],
    ['no attribution', only(approved(AGUI, { attribution: '' }))], ['collect not granted', only(approved(AGUI, { grants: { COLLECT: false, RETAIN: true, INTERNAL_ANALYSIS: true } }))],
    ['other source', only(approved(SLIM))],
  ] as const) {
    const r = await run(AGUI, [rel(11, '2026-12-23T23:00:00Z'), ...prev], prevStateOf(prev), decisions as ReadonlyMap<string, ReleaseNotesRightsDecision>);
    assert.deepEqual(releasesOf(r.observations)[0].detail, plain, label);
  }
  const w = await run(WEBMCP, [rel(11, '2026-12-23T23:00:00Z'), ...prev], prevStateOf(prev), parsed.decisions);
  assert.deepEqual(releasesOf(w.observations)[0].detail, plain, 'WebMCP collects nothing under the committed file');
  ok('deferred, denied, expired, not-yet-effective, unattributed, ungranted, other-source and WebMCP: no capture, detail unchanged');

  // 5. Only NEW releases carry notes: a release already in the previous window yields no observation at all.
  const same = await run(AGUI, prev, prevStateOf(prev), only(approved(AGUI)));
  assert.equal(releasesOf(same.observations).length, 0);
  ok('no new release, no observation, no capture (no backfill)');

  // 6. Over the 8192-byte detail ceiling (heavy JSON escaping): notes dropped, skip recorded, observation kept.
  const escapey = '\\"'.repeat(3000);
  const e = await run(AGUI, [rel(12, '2026-12-23T23:00:00Z', escapey), ...prev], prevStateOf(prev), only(approved(AGUI)));
  assert.deepEqual(releasesOf(e.observations)[0].detail, { ...plain, tag: 'v12', releaseNotesSkipped: 'DETAIL_CEILING' });
  ok('detail ceiling: excerpt dropped with releaseNotesSkipped=DETAIL_CEILING, observation still written');

  // 7. Release window: SLIM asks for 30, every other repository still 10 (registry responses stay under the 1 MB cap).
  assert.equal(releaseWindowFor('agntcy/slim'), 30);
  assert.equal(releaseWindowFor('ag-ui-protocol/ag-ui'), 10);
  assert.equal(releaseWindowFor('modelcontextprotocol/registry'), 10);
  const s0 = await run(SLIM, [rel(1, '2026-12-01T00:00:00Z')], null, new Map());
  assert.ok(s0.calls.some((u) => u.endsWith('/repos/agntcy/slim/releases?per_page=30')));
  const g0 = await run(AGUI, [rel(1, '2026-12-01T00:00:00Z')], null, new Map());
  assert.ok(g0.calls.some((u) => u.endsWith('/repos/ag-ui-protocol/ag-ui/releases?per_page=10')));
  ok('window: agntcy/slim per_page=30, all others unchanged at per_page=10');

  // 8. Burst: 18 releases published between two runs are all observed (the 10-window saw only the newest 10).
  const t = (h: number) => new Date(Date.UTC(2026, 11, 21, 0, 0, 0) + h * 60_000).toISOString();
  const old10 = Array.from({ length: 10 }, (_, i) => rel(100 + i, t(i))).reverse();
  const burst18 = Array.from({ length: 18 }, (_, i) => rel(200 + i, t(600 + i))).reverse();
  const b = await run(SLIM, [...burst18, ...old10], prevStateOf(old10), new Map());
  assert.equal(releasesOf(b.observations).length, 18);
  ok('burst of 18 between runs: all 18 observed with the 30-window');

  // 9. Widening guard: the first run after the change sees 20 OLDER releases for the first time; they are history.
  const older20 = Array.from({ length: 20 }, (_, i) => rel(i + 1, t(-1000 + i))).reverse();
  const newer2 = [rel(301, t(900)), rel(300, t(899))];
  const g = await run(SLIM, [...newer2, ...old10, ...older20].slice(0, 30), prevStateOf(old10), only(approved(SLIM)));
  const gObs = releasesOf(g.observations);
  assert.deepEqual(gObs.map((o) => o.detail.tag).sort(), ['v300', 'v301']);
  assert.ok(gObs.every((o) => o.detail.releaseNotes), 'and only the genuinely new ones carry notes');
  ok('window widening: older releases newly visible are not reported as new and carry no notes (no backfill)');

  // 10. Baseline (first run of a source) still records only the newest release.
  const base = await run(SLIM, burst18, null, only(approved(SLIM)));
  assert.equal(releasesOf(base.observations).length, 1);
  ok('baseline: newest release only, as before');

  console.log(`protocol watch release notes: ${passed} checks passed`);
}
main().catch((e) => { console.error(e); process.exit(1); });
