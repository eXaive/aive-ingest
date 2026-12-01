/** Reconciliation only: confirmPublished performs GET status reads and this file has no provider create call. */
import { q,endIngestPool } from '../lib/ingest/db';import{confirmPublished,PublishNotConfirmed}from'../lib/broadcast/publishConfirm';import{markConfirmed,markConfirmationFailed,touchConfirmationPending}from'../lib/broadcast/publicationAttempts';import{DAILY_POSTING_ACCOUNTS,POSTED_LAST_24H_SQL,postedNothingAccounts,postedNothingMessage,pausedAccountsNote,DAILY_FORMAT_EXPECTATIONS,FORMAT_LAST_CONFIRMED_SQL,silentFormatMessage}from'../lib/broadcast/dailyPostingAccounts';
/** Generic (TikTok-era) BLOTATO reconciliation candidates. Runs as the scoped `aive_ingest` role, which may read ONLY
 * broadcast_publication_attempts (it holds no privilege on broadcast_accounts in the hosted schema), so every predicate
 * uses columns of that table alone.
 *  - Kids YouTube distribution attempts (editorial-video from broadcast_content_media) are excluded: AIVE reconciles those
 *    itself with YouTube identity checks and slot receipts.
 *  - Direct-provider attempts are excluded by their immutable intent key: AIVE's direct Bluesky announcements are
 *    `article-announcement:<article>:bluesky:did:<...>` (the account is a DID; a Blotato-routed Bluesky account is
 *    numeric and stays eligible). The AIVE authorization fence pins that format at reservation and forbids changing it,
 *    so such an attempt is never polled whatever its submission id looks like.
 *  - Only Blotato-shaped submission ids are polled; an at:// record URI never is. The client guard in main() repeats it.
 * Unselected rows are not touched (no fail/confirm/delete). */
export const BLOTATO_SUBMISSION_ID = /^[A-Za-z0-9_-]{1,200}$/;
export const isBlotatoSubmissionId = (id: unknown): id is string => typeof id === 'string' && BLOTATO_SUBMISSION_ID.test(id);
export const RECONCILE_CANDIDATES_SQL="select id,provider_submission_id from broadcast_publication_attempts where state in ('provider_accepted','confirmation_pending') and provider_submission_id is not null and not (source_kind='broadcast_content_media' and purpose='editorial-video') and not (source_kind='autopilot_article' and intent_key like 'article-announcement:%:bluesky:did:%') and provider_submission_id ~ '^[A-Za-z0-9_-]{1,200}$' order by coalesce(last_confirmation_at,created_at) limit 25";
function providerKey():string{const value=process.env.BLOTATO_API_KEY?.trim();if(!value)throw new Error('BLOTATO_API_KEY is not set');return value}
export async function main(){const key=providerKey();const rows=await q<{id:string;provider_submission_id:string}>(RECONCILE_CANDIDATES_SQL);for(const row of rows){
    // Client-boundary guard (defence in depth): a non-Blotato identifier never reaches the Blotato status API and the row is left untouched.
    if(!isBlotatoSubmissionId(row.provider_submission_id)){console.log(`reconcile: skipped attempt ${row.id}: submission id is not a Blotato id (left unchanged)`);continue}
    try{const result=await confirmPublished(row.provider_submission_id,key);await markConfirmed(row.id,result.publicUrl)}catch(error){if(error instanceof PublishNotConfirmed&&error.terminal)await markConfirmationFailed(row.id,error.message);else await touchConfirmationPending(row.id,error instanceof Error?error.message:String(error))}}
  // After reconciling: an account that should post every day but has 0 confirmed posts in 24 h fails the run.
  const counted=await q<{account_id:string;n:number}>(POSTED_LAST_24H_SQL,[DAILY_POSTING_ACCOUNTS.map(a=>a.accountId)]);
  const paused=pausedAccountsNote();if(paused)console.log(paused);
  // A format that went silent behind another format that still posts (the 2026-11 Daily Post video) also fails the run.
  const formats=await q<{account_id:string;purpose:string;last_confirmed:string|null}>(FORMAT_LAST_CONFIRMED_SQL,[DAILY_FORMAT_EXPECTATIONS.map(e=>e.accountId),DAILY_FORMAT_EXPECTATIONS.map(e=>e.purpose)]);
  const failures=[postedNothingMessage(postedNothingAccounts(counted)),silentFormatMessage(formats)].filter(Boolean);
  return failures.length?failures.join('\n'):null}
if(require.main===module)main().then(async failure=>{await endIngestPool();if(failure){console.error(failure);process.exit(1)}}).catch(async error=>{console.error(error instanceof Error?error.message:error);await endIngestPool();process.exit(1)});
