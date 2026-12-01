/**
 * Per-UTC-day posting capacity for one Broadcast account, shared by Daily Post and Text Card.
 *
 * WHICH DAY A PUBLICATION BELONGS TO. A publication counts on the UTC day it was handed to the provider: the job's
 * created_at for job rows, and accepted_at (falling back to submitted_at, then created_at) for a confirmed attempt.
 * It must NOT count on the day it was confirmed. confirm_broadcast_publication rewrites capacity_day to the
 * confirmation date, and the reconciler that confirms is a GitHub schedule that drifts by hours. From 2026-11-24 the
 * evening intro was routinely confirmed after 00:00 UTC, so it was counted again the next day (once as that day's job,
 * once as the next day's attempt). Card + intro + yesterday's intro reached the 3-post ceiling, and the Daily Post
 * video silently stood down on 11-25, 11-27, 11-28 and 11-29.
 *
 * Unchanged from the previous inline query:
 *  - jobs created today (posted / pending_api) count;
 *  - a reserved attempt counts on its capacity_day (set by the claim and reset on a reclaim, never by a confirmation);
 *  - an attempt still in flight (submitting / provider_accepted / confirmation_pending / outcome_unknown) counts on
 *    EVERY day until it resolves, because nobody knows yet when it lands;
 *  - an attempt whose job is already counted today is not counted twice.
 * Changed: a confirmed attempt counts on its acceptance day, so a previous-day publication confirmed after midnight
 * no longer consumes today's capacity, while a previous-day job that was genuinely submitted today still counts today.
 *
 * $1 = broadcast_accounts.id, $2 = as-of timestamptz (null = now(); a value is used only by offline tests and replays).
 * The day boundary is UTC whatever the session time zone.
 */
const CLOCK = `clock AS (
  SELECT date_trunc('day', coalesce($2::timestamptz, now()) AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' AS day_start,
         (coalesce($2::timestamptz, now()) AT TIME ZONE 'UTC')::date AS day)`;

/** Posts for the account today, all formats together (the hard ceiling), as { n }. */
export const ACCOUNT_DAY_CAPACITY_SQL = `WITH ${CLOCK}
SELECT count(*)::int AS n FROM (
  SELECT 'job:' || j.id::text AS capacity_key
    FROM broadcast_job_accounts ja JOIN broadcast_jobs j ON j.id = ja.job_id CROSS JOIN clock c
   WHERE ja.account_id = $1 AND j.created_at >= c.day_start AND j.status IN ('posted','pending_api')
  UNION
  SELECT 'attempt:' || a.id::text
    FROM broadcast_publication_attempts a CROSS JOIN clock c
   WHERE a.account_id = $1
     AND ((a.state = 'reserved' AND a.capacity_day = c.day)
       OR (a.state = 'confirmed_published' AND coalesce(a.accepted_at, a.submitted_at, a.created_at) >= c.day_start)
       OR a.state IN ('submitting','provider_accepted','confirmation_pending','outcome_unknown'))
     AND NOT EXISTS (SELECT 1 FROM broadcast_jobs j WHERE j.id = a.job_id
                      AND j.created_at >= c.day_start AND j.status IN ('posted','pending_api'))
) capacity`;

/**
 * Per-format cadence today, as { videos, cards }, from the queue's own markers (used_at for video, card_posted_at for
 * cards), which also see a forced or hand-triggered run. A marker that a reconciler wrote today for an attempt accepted
 * on an earlier day is the same late-confirmation artefact and is not counted, unless the topic also has an attempt of
 * that format accepted today.
 */
export const TOPIC_FORMAT_COUNTS_SQL = `WITH ${CLOCK}
SELECT
  count(*) FILTER (WHERE q.used_at >= c.day_start AND NOT (${lateOnly('daily-video')}))::int AS videos,
  count(*) FILTER (WHERE q.card_posted_at >= c.day_start AND NOT (${lateOnly('text-card')}))::int AS cards
FROM broadcast_topic_queue q CROSS JOIN clock c`;

function lateOnly(purpose: 'daily-video' | 'text-card'): string {
  const mine = `a.account_id = $1 AND a.source_kind = 'broadcast_topic' AND a.source_id = q.id::text AND a.purpose = '${purpose}'`;
  return `EXISTS (SELECT 1 FROM broadcast_publication_attempts a WHERE ${mine} AND a.state = 'confirmed_published'
            AND a.confirmed_at >= c.day_start AND coalesce(a.accepted_at, a.submitted_at, a.created_at) < c.day_start)
     AND NOT EXISTS (SELECT 1 FROM broadcast_publication_attempts a WHERE ${mine}
            AND coalesce(a.accepted_at, a.submitted_at, a.created_at) >= c.day_start)`;
}

type Query = <T>(text: string, params?: unknown[]) => Promise<T[]>;

/** Today's counts for one account: total across formats (the hard ceiling) plus the per-format cadence counts. */
export async function postingCountsToday(q: Query, accountId: string, asOf: Date | null = null) {
  const [capacity] = await q<{ n: number }>(ACCOUNT_DAY_CAPACITY_SQL, [accountId, asOf]);
  const [formats] = await q<{ videos: number; cards: number }>(TOPIC_FORMAT_COUNTS_SQL, [accountId, asOf]);
  return { total: Number(capacity?.n ?? 0), videos: Number(formats?.videos ?? 0), cards: Number(formats?.cards ?? 0) };
}
