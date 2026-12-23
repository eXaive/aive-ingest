/**
 * Release-note capture for Protocol Watch (AP-1, owner-approved 2026-12-23: a 14-day INTERNAL trial for
 * github:ag-ui-protocol/ag-ui and github:agntcy/slim only; WebMCP deferred).
 *
 * Port of the platform's lib/intelReports/daily/releaseNotes.ts (aive-platform), which is canonical; keep the two in
 * step. The platform reads what this stores (heldReleaseNotes) and refuses anything that does not verify.
 *
 * Permission is EXPLICIT and fails closed (captureAuthorization): only a decision with status "APPROVED", decided by the
 * owner, with an approval reference, a basis URL, an attribution notice, COLLECT and RETAIN both granted, and a
 * retrieval date inside [decidedOn, expiresOn] authorizes capture. DEFERRED, DENIED, expired, not-yet-effective,
 * duplicate or malformed entries never do, and neither does a software licence. The grant covers COLLECT, RETAIN and
 * INTERNAL_ANALYSIS of release text only: redistribution, public datasets and model training are not expressible here.
 *
 * Bounded: an excerpt of at most 6,000 bytes plus hashes of the excerpt and the full body, inside the observation's
 * existing detail (CHECK <= 8192 bytes; detailFits). No extra HTTP request: the body is already in /releases.
 * No backfill: only releases this collector reports as new carry notes.
 */
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';

export const RELEASE_NOTES_CAPTURE = { id: 'aive.release_notes.capture.v1', excerptMaxBytes: 6_000, detailCeilingBytes: 8_192 } as const;
export const RELEASE_NOTES_DECISIONS_SCHEMA = 'aive.release_notes.rights_decisions.v2' as const;
export const DECISIONS_PATH = join(__dirname, '..', '..', 'config', 'release-notes-rights-decisions.json');

/**
 * The reviewed GitHub sources whose release text MAY be decided by the owner (platform RELEASE_BODY_RIGHTS_PROPOSAL,
 * eligibility CANDIDATE_OWNER_REVIEW_REQUIRED, 2026-12-22). Eligibility is not permission. The three excluded sources
 * (modelcontextprotocol/modelcontextprotocol, modelcontextprotocol/registry, agntcy/slim-spec) are absent on purpose.
 */
export const RELEASE_BODY_CANDIDATES: ReadonlySet<string> = new Set([
  'github:a2aproject/a2a', 'github:a2ui-project/a2ui', 'github:ag-ui-protocol/ag-ui', 'github:agent-network-protocol/agentnetworkprotocol',
  'github:agentic-commerce-protocol/agentic-commerce-protocol', 'github:agentnameservice/ans-spec', 'github:agntcy/dir', 'github:agntcy/oasf',
  'github:agntcy/observe', 'github:agntcy/slim', 'github:aidecentralized/nanda-quilt-of-registries-and-verified-agentfacts', 'github:ards-project/ard-spec',
  'github:google-agentic-commerce/ap2', 'github:nlweb-ai/nlweb', 'github:open-telemetry/semantic-conventions', 'github:open-telemetry/semantic-conventions-genai',
  'github:projnanda/nanda-index-v2', 'github:universal-commerce-protocol/ucp', 'github:webmachinelearning/webmcp', 'github:x402-foundation/x402',
]);

export type ReleaseNotesDecisionStatus = 'APPROVED' | 'DEFERRED' | 'DENIED';
export interface ReleaseNotesRightsDecision {
  sourceId: string; status: ReleaseNotesDecisionStatus; decidedBy: 'owner';
  decidedOn: string; expiresOn: string; approvalRef: string; basisUrl: string; answers: string; attribution: string;
  grants: { COLLECT: boolean; RETAIN: boolean; INTERNAL_ANALYSIS: boolean };
}
export interface ReleaseNotesDetail {
  method: typeof RELEASE_NOTES_CAPTURE.id;
  excerpt: string; excerptSha256: string; excerptBytes: number;
  fullSha256: string; fullBytes: number; truncated: boolean;
  retrievedAt: string; releaseId: number; apiUrl: string;
  rightsDecision: { status: 'APPROVED'; decidedOn: string; expiresOn: string; approvalRef: string; basisUrl: string };
  attribution: { sourceId: string; repository: string; tag: string; releaseUrl: string; notice: string };
}
export type CaptureAuthorization = { authorized: true } | { authorized: false; reason: string };
const DAY = /^\d{4}-\d{2}-\d{2}$/;
const sha = (s: string) => createHash('sha256').update(s, 'utf8').digest('hex');

export function captureAuthorization(decision: ReleaseNotesRightsDecision | undefined, sourceId: string, retrievedAt: string): CaptureAuthorization {
  const no = (reason: string): CaptureAuthorization => ({ authorized: false, reason });
  if (!decision) return no('NO_DECISION');
  if (decision.sourceId !== sourceId) return no('DECISION_FOR_OTHER_SOURCE');
  if (!RELEASE_BODY_CANDIDATES.has(sourceId)) return no('SOURCE_NOT_ELIGIBLE');
  if (decision.status !== 'APPROVED') return no(`STATUS_${String(decision.status ?? 'MISSING').toUpperCase()}`);
  if (decision.decidedBy !== 'owner') return no('NOT_DECIDED_BY_OWNER');
  if (typeof decision.approvalRef !== 'string' || !decision.approvalRef.trim()) return no('NO_APPROVAL_REF');
  if (typeof decision.basisUrl !== 'string' || !/^https:\/\//.test(decision.basisUrl)) return no('NO_BASIS_URL');
  if (typeof decision.attribution !== 'string' || !decision.attribution.trim()) return no('NO_ATTRIBUTION');
  if (!decision.grants || decision.grants.COLLECT !== true || decision.grants.RETAIN !== true) return no('COLLECT_AND_RETAIN_NOT_GRANTED');
  if (!DAY.test(String(decision.decidedOn)) || !DAY.test(String(decision.expiresOn)) || decision.expiresOn < decision.decidedOn) return no('INVALID_DECISION_DATES');
  const day = String(retrievedAt).slice(0, 10);
  if (!DAY.test(day)) return no('INVALID_RETRIEVAL_TIME');
  if (day < decision.decidedOn) return no('NOT_YET_EFFECTIVE');
  if (day > decision.expiresOn) return no('EXPIRED');
  return { authorized: true };
}

export function parseRightsDecisions(json: unknown): { decisions: Map<string, ReleaseNotesRightsDecision>; rejected: { index: number; reason: string }[] } {
  const decisions = new Map<string, ReleaseNotesRightsDecision>(), rejected: { index: number; reason: string }[] = [];
  const list = (json as { decisions?: unknown } | null)?.decisions;
  if ((json as { schema?: unknown } | null)?.schema !== RELEASE_NOTES_DECISIONS_SCHEMA || !Array.isArray(list)) return { decisions, rejected: [{ index: -1, reason: 'BAD_FILE_SCHEMA' }] };
  const counts = new Map<string, number>();
  for (const d of list) if (d && typeof d.sourceId === 'string') counts.set(d.sourceId, (counts.get(d.sourceId) ?? 0) + 1);
  list.forEach((d: Partial<ReleaseNotesRightsDecision>, index: number) => {
    if (!d || typeof d.sourceId !== 'string') { rejected.push({ index, reason: 'NO_SOURCE_ID' }); return; }
    if ((counts.get(d.sourceId) ?? 0) > 1) { rejected.push({ index, reason: 'DUPLICATE_SOURCE_ID' }); return; }
    if (!['APPROVED', 'DEFERRED', 'DENIED'].includes(String(d.status))) { rejected.push({ index, reason: 'UNKNOWN_STATUS' }); return; }
    decisions.set(d.sourceId, d as ReleaseNotesRightsDecision);
  });
  return { decisions, rejected };
}

let cached: Map<string, ReleaseNotesRightsDecision> | null = null;
/** The committed decisions file, read once per process. Absent or unreadable means NO decisions (nothing captured). */
export function loadRightsDecisions(path = DECISIONS_PATH): Map<string, ReleaseNotesRightsDecision> {
  if (cached && path === DECISIONS_PATH) return cached;
  let parsed: ReturnType<typeof parseRightsDecisions>;
  try { parsed = parseRightsDecisions(JSON.parse(readFileSync(path, 'utf8'))); } catch { parsed = { decisions: new Map(), rejected: [{ index: -1, reason: 'UNREADABLE' }] }; }
  if (parsed.rejected.length) console.log(`[protocol-watch] release-notes decisions rejected: ${parsed.rejected.map((r) => `#${r.index} ${r.reason}`).join(', ')}`);
  if (path === DECISIONS_PATH) cached = parsed.decisions;
  return parsed.decisions;
}

/** Whole UTF-8 characters from the start, at most maxBytes. */
export function utf8Prefix(s: string, maxBytes: number): string {
  if (Buffer.byteLength(s, 'utf8') <= maxBytes) return s;
  let out = '', used = 0;
  for (const ch of s) { const b = Buffer.byteLength(ch, 'utf8'); if (used + b > maxBytes) break; out += ch; used += b; }
  return out;
}

export function captureReleaseNotes(x: { sourceId: string; target: string; releaseId: number; tag: string; body: unknown; retrievedAt: string; decisions: ReadonlyMap<string, ReleaseNotesRightsDecision> }): ReleaseNotesDetail | null {
  const decision = x.decisions.get(x.sourceId);
  if (!captureAuthorization(decision, x.sourceId, x.retrievedAt).authorized || !decision) return null;
  if (typeof x.body !== 'string' || !x.body.trim()) return null;
  const body = x.body.replace(/\r\n/g, '\n');
  const excerpt = utf8Prefix(body, RELEASE_NOTES_CAPTURE.excerptMaxBytes);
  return {
    method: RELEASE_NOTES_CAPTURE.id, excerpt, excerptSha256: sha(excerpt), excerptBytes: Buffer.byteLength(excerpt, 'utf8'),
    fullSha256: sha(body), fullBytes: Buffer.byteLength(body, 'utf8'), truncated: excerpt.length < body.length,
    retrievedAt: x.retrievedAt, releaseId: x.releaseId, apiUrl: `https://api.github.com/repos/${x.target}/releases/${x.releaseId}`,
    rightsDecision: { status: 'APPROVED', decidedOn: decision.decidedOn, expiresOn: decision.expiresOn, approvalRef: decision.approvalRef, basisUrl: decision.basisUrl },
    attribution: { sourceId: x.sourceId, repository: `https://github.com/${x.target}`, tag: x.tag,
      releaseUrl: `https://github.com/${x.target}/releases/tag/${encodeURIComponent(x.tag)}`, notice: decision.attribution },
  };
}

/** The observation detail must still satisfy the table's CHECK (uncompressed JSON size: conservative). */
export const detailFits = (detail: Record<string, unknown>) => Buffer.byteLength(JSON.stringify(detail), 'utf8') <= RELEASE_NOTES_CAPTURE.detailCeilingBytes;
