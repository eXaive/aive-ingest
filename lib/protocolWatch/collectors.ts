/**
 * Protocol watch collectors (Phase 2): GitHub repository state/releases/tags and IETF Internet-Draft revisions.
 *
 * Each collector returns a NORMALISED STATE (only fields that matter; volatile counters such as stars, forks,
 * open issues and pushed_at are deliberately excluded so the history is write-on-change, not write-every-run) and
 * the observations implied by comparing it with the previous state.
 *
 * Release vs tag: a GitHub Release (non-draft) in a catalogued official repository is RELEASE_PUBLISHED; a git tag
 * with no matching release is only TAG_CREATED. Neither is described as an official protocol release beyond that.
 * A first observation (no previous state) records a baseline: the newest release and the current draft revision only,
 * never the whole back catalogue.
 */
import { createHash } from 'node:crypto';
import type { CatalogueSource } from './catalogue';
import type { WatchHttp } from './http';
import { captureReleaseNotes, detailFits, loadRightsDecisions, type ReleaseNotesRightsDecision } from './releaseNotes';

export type ObservationKind = 'REPOSITORY_STATE' | 'RELEASE_PUBLISHED' | 'TAG_CREATED' | 'DRAFT_REVISION' | 'REPOSITORY_ARCHIVED' | 'REPOSITORY_RELOCATED';
export interface Observation { observationId: string; kind: ObservationKind; title: string; url: string | null; sourcePublishedAt: string | null; detail: Record<string, unknown> }
export type CollectResult =
  | { outcome: 'SUCCESS'; state: Record<string, unknown>; stateHash: string; observations: Observation[]; httpStatus: number }
  | { outcome: 'UNAVAILABLE'; httpStatus: number; errorCode: string };

const MAX_RELEASES = 10;
/**
 * Per-repository release window (AP-1 completeness fix, 2026-12-23). agntcy/slim publishes its monorepo crates in
 * bursts of up to 18 releases at once, so a 10-release window missed 50 of its 70 releases since 2026-11-06 (releases
 * older than the newest 10 at run time were never seen). 30 covers a burst between two 12-hour runs at about 140 KB per
 * response. Not raised globally: modelcontextprotocol/registry is already about 685 KB at 10 (the cap is 1 MB).
 */
const RELEASE_WINDOW_OVERRIDES: Readonly<Record<string, number>> = { 'agntcy/slim': 30 };
export const releaseWindowFor = (target: string) => RELEASE_WINDOW_OVERRIDES[target] ?? MAX_RELEASES;
const MAX_TAGS = 20;

export function stableStringify(v: unknown): string {
  if (Array.isArray(v)) return `[${v.map(stableStringify).join(',')}]`;
  if (v && typeof v === 'object') return `{${Object.keys(v as object).sort().map((k) => `${JSON.stringify(k)}:${stableStringify((v as Record<string, unknown>)[k])}`).join(',')}}`;
  return JSON.stringify(v ?? null);
}
export const sha256 = (s: string) => createHash('sha256').update(s).digest('hex');
export const hashState = (state: Record<string, unknown>) => sha256(stableStringify(state));
const obsId = (sourceId: string, kind: ObservationKind, key: string) => sha256(`${sourceId}\u0000${kind}\u0000${key}`);
const httpsOrNull = (u: unknown) => (typeof u === 'string' && /^https:\/\//.test(u) && u.length <= 600 ? u : null);
/** Only timestamps that state their zone; an ambiguous local time is recorded as unknown rather than guessed. */
const isoOrNull = (u: unknown) => (typeof u === 'string' && /(Z|[+-]\d{2}:?\d{2})$/.test(u) && Number.isFinite(Date.parse(u)) ? new Date(u).toISOString() : null);
const clip = (s: unknown, n = 300) => (typeof s === 'string' && s.trim() ? s.trim().slice(0, n) : null);

function githubHeaders(): Record<string, string> {
  const h: Record<string, string> = { Accept: 'application/vnd.github+json', 'X-GitHub-Api-Version': '2022-11-28' };
  if (process.env.GITHUB_TOKEN) h.Authorization = `Bearer ${process.env.GITHUB_TOKEN}`;
  return h;
}

interface GhRepo { full_name?: string; html_url?: string; archived?: boolean; disabled?: boolean; default_branch?: string; license?: { spdx_id?: string } | null; visibility?: string }
interface GhRelease { id?: number; tag_name?: string; name?: string | null; html_url?: string; draft?: boolean; prerelease?: boolean; published_at?: string | null; body?: string | null }
interface GhTag { name?: string }

/** opts are for tests; in production decisions come from config/release-notes-rights-decisions.json and the clock is real. */
export async function collectGithub(source: CatalogueSource, http: WatchHttp, previous: Record<string, unknown> | null, opts: { decisions?: ReadonlyMap<string, ReleaseNotesRightsDecision>; now?: () => string } = {}): Promise<CollectResult> {
  const window = releaseWindowFor(source.target);
  const base = `https://api.github.com/repos/${source.target}`;
  const repo = await http.getJson<GhRepo>(base, githubHeaders());
  if (!repo.body) return { outcome: 'UNAVAILABLE', httpStatus: repo.status, errorCode: `HTTP_${repo.status}` };
  const rel = await http.getJson<GhRelease[]>(`${base}/releases?per_page=${window}`, githubHeaders());
  const retrievedAt = (opts.now ?? (() => new Date().toISOString()))();
  const tags = await http.getJson<GhTag[]>(`${base}/tags?per_page=${MAX_TAGS}`, githubHeaders());
  const releases = (Array.isArray(rel.body) ? rel.body : [])
    .filter((r) => r && r.draft !== true && typeof r.tag_name === 'string' && typeof r.id === 'number')
    .slice(0, window)
    .map((r) => ({ id: r.id!, tag: r.tag_name!.slice(0, 200), name: clip(r.name, 200), prerelease: r.prerelease === true, publishedAt: isoOrNull(r.published_at), url: httpsOrNull(r.html_url), body: typeof r.body === 'string' ? r.body : null }));
  const tagNames = (Array.isArray(tags.body) ? tags.body : []).map((t) => (typeof t?.name === 'string' ? t.name.slice(0, 200) : null)).filter((t): t is string => !!t).slice(0, MAX_TAGS);
  const state = {
    kind: 'github_repository',
    fullName: typeof repo.body.full_name === 'string' ? repo.body.full_name : source.target,
    archived: repo.body.archived === true,
    disabled: repo.body.disabled === true,
    defaultBranch: clip(repo.body.default_branch, 100),
    license: clip(repo.body.license?.spdx_id, 60),
    releases: releases.map(({ id, tag, name, prerelease, publishedAt }) => ({ id, tag, name, prerelease, publishedAt })),
    tags: tagNames,
  };
  const observations: Observation[] = [];
  const prevReleases = new Set(Array.isArray(previous?.releases) ? (previous!.releases as { id: number }[]).map((r) => r.id) : []);
  const prevTags = new Set(Array.isArray(previous?.tags) ? (previous!.tags as string[]) : []);
  const releaseTags = new Set(releases.map((r) => r.tag));
  // A release absent from the previous window is NEW only if it is not older than that window's oldest release: when a
  // window widens (RELEASE_WINDOW_OVERRIDES) the older releases now visible were published before the previous run and
  // are history, not news (and capturing their text would be an unapproved backfill). Undated releases keep the old rule.
  const prevDates = (Array.isArray(previous?.releases) ? (previous!.releases as { publishedAt?: string | null }[]) : []).map((r) => r.publishedAt).filter((d): d is string => typeof d === 'string');
  const prevOldest = prevDates.length ? prevDates.reduce((a, b) => (a < b ? a : b)) : null;
  const newReleases = previous ? releases.filter((r) => !prevReleases.has(r.id) && !(prevOldest && r.publishedAt && r.publishedAt < prevOldest)) : releases.slice(0, 1);
  const decisions = opts.decisions ?? loadRightsDecisions();
  for (const r of newReleases) {
    observations.push({
      observationId: obsId(source.sourceId, 'RELEASE_PUBLISHED', String(r.id)), kind: 'RELEASE_PUBLISHED', title: (r.name ?? r.tag).slice(0, 300),
      url: r.url, sourcePublishedAt: r.publishedAt, detail: releaseDetail(source, r, !previous, retrievedAt, decisions),
    });
  }
  if (previous) {
    for (const t of tagNames) {
      if (!prevTags.has(t) && !releaseTags.has(t)) {
        observations.push({ observationId: obsId(source.sourceId, 'TAG_CREATED', t), kind: 'TAG_CREATED', title: t, url: `https://github.com/${state.fullName}/tree/${encodeURIComponent(t)}`, sourcePublishedAt: null, detail: { note: 'git tag without a GitHub Release; not necessarily an official release' } });
      }
    }
    if (previous.archived === false && state.archived) observations.push({ observationId: obsId(source.sourceId, 'REPOSITORY_ARCHIVED', state.fullName), kind: 'REPOSITORY_ARCHIVED', title: `${state.fullName} archived`, url: `https://github.com/${state.fullName}`, sourcePublishedAt: null, detail: {} });
    if (typeof previous.fullName === 'string' && previous.fullName.toLowerCase() !== state.fullName.toLowerCase()) {
      observations.push({ observationId: obsId(source.sourceId, 'REPOSITORY_RELOCATED', `${previous.fullName}->${state.fullName}`), kind: 'REPOSITORY_RELOCATED', title: `${previous.fullName} moved to ${state.fullName}`, url: `https://github.com/${state.fullName}`, sourcePublishedAt: null, detail: { from: previous.fullName, to: state.fullName } });
    }
  }
  return { outcome: 'SUCCESS', state, stateHash: hashState(state), observations, httpStatus: repo.status };
}

/** Observation detail for a new release, with the owner-approved release-note excerpt when (and only when) authorized. */
function releaseDetail(source: CatalogueSource, r: { id: number; tag: string; prerelease: boolean; body: string | null }, baseline: boolean, retrievedAt: string, decisions: ReadonlyMap<string, ReleaseNotesRightsDecision>): Record<string, unknown> {
  const detail: Record<string, unknown> = { tag: r.tag, prerelease: r.prerelease, baseline };
  const notes = captureReleaseNotes({ sourceId: source.sourceId, target: source.target, releaseId: r.id, tag: r.tag, body: r.body, retrievedAt, decisions });
  if (!notes) return detail;
  const withNotes = { ...detail, releaseNotes: notes };
  return detailFits(withNotes) ? withNotes : { ...detail, releaseNotesSkipped: 'DETAIL_CEILING' };
}

interface IetfDoc { name?: string; rev?: string; title?: string; time?: string; expires?: string; abstract?: string }

export async function collectIetfDraft(source: CatalogueSource, http: WatchHttp, previous: Record<string, unknown> | null): Promise<CollectResult> {
  const res = await http.getJson<IetfDoc>(`https://datatracker.ietf.org/api/v1/doc/document/${source.target}/?format=json`);
  if (!res.body) return { outcome: 'UNAVAILABLE', httpStatus: res.status, errorCode: `HTTP_${res.status}` };
  const rev = clip(res.body.rev, 10);
  if (!rev || res.body.name !== source.target) return { outcome: 'UNAVAILABLE', httpStatus: res.status, errorCode: 'UNEXPECTED_DOCUMENT' };
  const state = { kind: 'ietf_draft', name: source.target, rev, title: clip(res.body.title), revisedAt: isoOrNull(res.body.time), expires: isoOrNull(res.body.expires) };
  const observations: Observation[] = [];
  if (!previous || previous.rev !== rev) {
    observations.push({
      observationId: obsId(source.sourceId, 'DRAFT_REVISION', rev), kind: 'DRAFT_REVISION', title: `${source.target}-${rev}`,
      url: `https://datatracker.ietf.org/doc/${source.target}/${rev}/`, sourcePublishedAt: state.revisedAt, detail: { previousRev: previous?.rev ?? null, baseline: !previous, note: 'An Internet-Draft is a work in progress, not a standard.' },
    });
  }
  return { outcome: 'SUCCESS', state, stateHash: hashState(state), observations, httpStatus: res.status };
}

interface GhContents { sha?: string; size?: number; encoding?: string; content?: string; path?: string }

/** Keep the snapshot state inside the evidence table's ceiling (pg_column_size(state) <= 65536). */
export const MAX_STATE_BYTES = 60_000;
const MAX_FILE_SERVICES = 300;
const MAX_FILE_ENDPOINTS = 40;

/**
 * GITHUB_FILE (Phase 6C): read ONE named file in an allowlisted repository whose licence covers it, through the same
 * GitHub REST API and token as the repository collector. Target is `owner/repo:path`.
 *
 * The state is the file's blob sha plus a NORMALISED projection of its advertised terms (service identity, categories,
 * and each endpoint's payment method, currency and amount VERBATIM). The file carries no volatile counter, so
 * write-on-change gives a clean price and listing history: a snapshot row appears only when a supplier actually
 * changes something. No observation is emitted: protocol_evidence_observations.kind is a closed CHECK list of six
 * repository/draft kinds and a new kind would need a migration. The snapshot IS the history.
 *
 * Nothing is interpreted here: an amount stays the source's own string and an asset identifier stays its own
 * identifier. Turning those into money is the platform's job, and only where the asset is established.
 */
export async function collectGithubFile(source: CatalogueSource, http: WatchHttp, previous: Record<string, unknown> | null): Promise<CollectResult> {
  void previous;
  const sep = source.target.indexOf(':');
  const repo = sep > 0 ? source.target.slice(0, sep) : '';
  const path = sep > 0 ? source.target.slice(sep + 1) : '';
  if (!repo || !path) return { outcome: 'UNAVAILABLE', httpStatus: 0, errorCode: 'BAD_TARGET' };
  const res = await http.getJson<GhContents>(`https://api.github.com/repos/${repo}/contents/${path.split('/').map(encodeURIComponent).join('/')}`, githubHeaders());
  if (!res.body) return { outcome: 'UNAVAILABLE', httpStatus: res.status, errorCode: `HTTP_${res.status}` };
  const b = res.body;
  if (typeof b.content !== 'string' || b.encoding !== 'base64' || typeof b.sha !== 'string') return { outcome: 'UNAVAILABLE', httpStatus: res.status, errorCode: 'UNEXPECTED_DOCUMENT' };
  let parsed: unknown;
  try { parsed = JSON.parse(Buffer.from(b.content, 'base64').toString('utf8')); } catch { return { outcome: 'UNAVAILABLE', httpStatus: res.status, errorCode: 'BAD_JSON' }; }
  const state = projectServiceRegistry(parsed, { repo, path, blobSha: b.sha });
  if (!state) return { outcome: 'UNAVAILABLE', httpStatus: res.status, errorCode: 'UNEXPECTED_DOCUMENT' };
  return { outcome: 'SUCCESS', state, stateHash: hashState(state), observations: [], httpStatus: res.status };
}

/**
 * The MPP service registry shape: { services: [{ id, domain, manifest: { name, categories, endpoints[] } }] }.
 * Returns null when the document is not that shape, so an unexpected file is UNAVAILABLE rather than half-read.
 * The projection is trimmed deterministically (priced endpoints first) until it fits MAX_STATE_BYTES, and says so.
 */
export function projectServiceRegistry(parsed: unknown, file: { repo: string; path: string; blobSha: string }): Record<string, unknown> | null {
  const raw = (parsed as { services?: unknown })?.services;
  if (!Array.isArray(raw)) return null;
  const services = raw.slice(0, MAX_FILE_SERVICES).map((s) => {
    const svc = s as { id?: unknown; domain?: unknown; manifest?: { name?: unknown; categories?: unknown; endpoints?: unknown } };
    const eps = (Array.isArray(svc.manifest?.endpoints) ? svc.manifest!.endpoints : []) as { method?: unknown; path?: unknown; description?: unknown; payment?: Record<string, unknown> }[];
    const projected = eps.map((e) => ({
      method: clip(e.method, 10), path: clip(e.path, 200), description: clip(e.description, 160),
      payment: e.payment
        ? {
            intent: clip(e.payment.intent, 20), method: clip(e.payment.method, 30),
            amount: typeof e.payment.amount === 'string' || typeof e.payment.amount === 'number' ? String(e.payment.amount).slice(0, 40) : null,
            currency: clip(e.payment.currency, 100),
          }
        : null,
    }));
    // Priced endpoints first, so a trim never drops a price in favour of a free route.
    projected.sort((a, b) => Number(!!b.payment?.amount) - Number(!!a.payment?.amount) || String(a.path).localeCompare(String(b.path)));
    return {
      id: clip(svc.id, 80), domain: clip(svc.domain, 200), name: clip(svc.manifest?.name, 160),
      categories: (Array.isArray(svc.manifest?.categories) ? svc.manifest!.categories : []).filter((c): c is string => typeof c === 'string').slice(0, 10),
      endpoints: projected.slice(0, MAX_FILE_ENDPOINTS),
    };
  }).filter((s) => s.id && s.domain && s.name);

  const build = (list: typeof services, cut: boolean) => ({ kind: 'service_registry_file', repo: file.repo, path: file.path, blobSha: file.blobSha, serviceCount: raw.length, services: list, truncated: cut });
  let trimmed = services;
  let truncated = raw.length > MAX_FILE_SERVICES;
  while (trimmed.length > 1 && Buffer.byteLength(stableStringify(build(trimmed, true)), 'utf8') > MAX_STATE_BYTES) {
    trimmed = trimmed.slice(0, Math.max(1, Math.floor(trimmed.length * 0.8)));
    truncated = true;
  }
  return build(trimmed, truncated);
}

/**
 * The evidence subject a source writes to. Existing methods keep the source id as the subject id and the default
 * 'watch_source' kind, so nothing about them changes. A GITHUB_FILE registry read is a 'registry_listing' subject,
 * which is what the platform's collected-listing reader selects — and the subject_id CHECK requires a `scheme:rest`
 * id whose scheme has no hyphen, which a `github-file:` source id does not satisfy.
 */
export function subjectFor(source: CatalogueSource): { subjectId: string; subjectKind: string } {
  if (source.method === 'GITHUB_FILE') return { subjectId: `${source.protocolId}:registry`, subjectKind: 'registry_listing' };
  return { subjectId: source.sourceId, subjectKind: 'watch_source' };
}

export function collectorFor(source: CatalogueSource) {
  if (source.method === 'GITHUB_REPOSITORY') return collectGithub;
  if (source.method === 'GITHUB_FILE') return collectGithubFile;
  if (source.method === 'IETF_DRAFT') return collectIetfDraft;
  return null;
}
