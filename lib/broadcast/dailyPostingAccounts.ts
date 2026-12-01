/**
 * Accounts that must receive at least one confirmed post every day, and the scheduled workers that feed them.
 * The hourly reconciler fails its run, naming the account, when one has 0 confirmed posts in the last 24 hours
 * (a stalled or silently skipping worker otherwise stays green). scripts/verify-publication-stall.ts checks these
 * ids against the worker constants.
 */
export const DAILY_POSTING_ACCOUNTS = [
  { accountId: '09726d10-857d-468f-8e01-b70361c17fa1', handle: 'mr.agent.infrastructure', workers: ['Broadcast Daily Post', 'Broadcast Text Card'] },
  { accountId: 'bd7d3219-0d23-4523-9f07-7b8bd4e55e74', handle: 'vice.marshal.kyli', workers: ['Broadcast Quiz Card (GTA)'] },
] as const;

/**
 * Accounts deliberately taken out of the daily check. They are not monitored for POSTED_NOTHING_24H, but every
 * reconcile run names them (pausedAccountsNote) so a paused account stays visible instead of silently dropping out.
 * To restore one: reconnect it, re-enable its workflow, then move it back into DAILY_POSTING_ACCOUNTS.
 */
export const PAUSED_POSTING_ACCOUNTS = [
  { accountId: 'f05c3ccf-630d-4d74-ac28-6bc7cc560ba4', handle: 'wwwsnowbunnymafiacom', workers: ['Broadcast Quiz Card (Cat)'],
    status: 'PAUSED / DISCONNECTED', since: '2026-11-08',
    reason: 'TikTok account no longer connected in Blotato (every post HTTP 422 since 2026-10-21); workflow disabled 2026-11-08' },
] as const;

/** One log line naming each paused account, or null when none are paused. */
export function pausedAccountsNote(): string | null {
  if ((PAUSED_POSTING_ACCOUNTS as readonly unknown[]).length === 0) return null;
  return 'PAUSED_NOT_MONITORED: ' + PAUSED_POSTING_ACCOUNTS.map(a => `${a.handle} (${a.workers.join(' + ')}) ${a.status} since ${a.since}`).join('; ');
}

export const POSTED_LAST_24H_SQL = `select account_id::text as account_id, count(*)::int as n from broadcast_publication_attempts
  where account_id = any($1::uuid[]) and state = 'confirmed_published' and confirmed_at >= now() - interval '24 hours' group by account_id`;

/** Accounts from DAILY_POSTING_ACCOUNTS with no confirmed post in the counted rows. */
export function postedNothingAccounts(rows: readonly { account_id: string; n: number }[]) {
  const posted = new Set(rows.filter(r => Number(r.n) > 0).map(r => r.account_id));
  return DAILY_POSTING_ACCOUNTS.filter(a => !posted.has(a.accountId));
}

export function postedNothingMessage(accounts: ReturnType<typeof postedNothingAccounts>): string | null {
  if (accounts.length === 0) return null;
  return 'POSTED_NOTHING_24H: ' + accounts.map(a => `${a.handle} (fed by ${a.workers.join(' + ')})`).join('; ')
    + ' had 0 confirmed posts in the last 24 hours';
}

/**
 * Formats that must keep appearing even while another format on the same account keeps posting. POSTED_NOTHING_24H
 * cannot see that: from 2026-11-27 the Daily Post video stood down every day (green runs) while text cards kept
 * mr.agent.infrastructure "posting". The limit tolerates one dropped or late GitHub run (normal gaps are up to ~50 h)
 * and alarms on the second missing day.
 */
export const DAILY_FORMAT_EXPECTATIONS = [
  { accountId: '09726d10-857d-468f-8e01-b70361c17fa1', handle: 'mr.agent.infrastructure', purpose: 'daily-video',
    label: 'daily explainer video', limitHours: 60, workers: ['Broadcast Daily Post'] },
] as const;

export const FORMAT_LAST_CONFIRMED_SQL = `select account_id::text as account_id, purpose, max(confirmed_at) as last_confirmed
  from broadcast_publication_attempts where account_id = any($1::uuid[]) and purpose = any($2::text[])
  and state = 'confirmed_published' group by account_id, purpose`;

type FormatRow = { account_id: string; purpose: string; last_confirmed: string | Date | null };

/** One FORMAT_SILENT line naming each expected format with no confirmed post inside its limit, or null. */
export function silentFormatMessage(rows: readonly FormatRow[], now = Date.now()): string | null {
  const silent = DAILY_FORMAT_EXPECTATIONS.flatMap(e => {
    const row = rows.find(r => r.account_id === e.accountId && r.purpose === e.purpose);
    const at = row?.last_confirmed ? new Date(row.last_confirmed).getTime() : NaN;
    if (Number.isFinite(at) && now - at <= e.limitHours * 3_600_000) return [];
    const last = Number.isFinite(at) ? `last confirmed ${new Date(at).toISOString()} (${Math.floor((now - at) / 3_600_000)}h ago)` : 'never confirmed';
    return [`${e.handle} ${e.label} (fed by ${e.workers.join(' + ')}): ${last}, limit ${e.limitHours}h`];
  });
  return silent.length ? 'FORMAT_SILENT: ' + silent.join('; ') : null;
}
