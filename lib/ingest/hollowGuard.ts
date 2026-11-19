/**
 * lib/ingest/hollowGuard.ts — refuse a "hollow green" exit.
 *
 * WHY (MCP audit 2026-11-19). On 15 consecutive days (2026-10-14..10-28) the discover sweep's GitHub job ended
 * SUCCESS about 36 minutes in, with no completion line, no closed scan_runs row and a partial set of rows. The
 * log simply stops after the start line. That is the signature of Node draining its event loop while the
 * worker's main promise is still pending: nothing is left to run, so the process exits with code 0, and a
 * pending promise is not an error. Every downstream reader then saw a "successful" run.
 *
 * WHAT IT DOES. A worker wraps its main promise in runWorkerMain(). If the event loop drains ('beforeExit')
 * before that promise settles, the process exits 1 with a HOLLOW_EXIT line instead of 0. An explicit
 * process.exit() from the worker's own .then/.catch never reaches 'beforeExit', so normal behaviour is
 * unchanged. A promise that hangs while handles stay open is not caught here; the job timeout catches that,
 * and it is already red.
 *
 * Pure of I/O; the exit itself is injectable so scripts/verify-hollow-guard.ts can test it in-process.
 */

export const HOLLOW_EXIT_CODE = 1;

export interface HollowGuard {
  /** Mark the main promise as settled (resolved or rejected). */
  settle(): void;
  readonly settled: boolean;
}

/** Arm the guard for one worker. The returned handle must be settled when the worker's main promise settles. */
export function armHollowExitGuard(
  worker: string,
  proc: Pick<NodeJS.Process, 'once'> & { exitCode?: number | string | null } = process,
  log: (line: string) => void = (line) => console.error(line),
): HollowGuard {
  let settled = false;
  proc.once('beforeExit', () => {
    if (settled) return;
    log(`[${worker}] HOLLOW_EXIT: the event loop drained before the worker finished. No completion was recorded; ` +
      'exiting 1 so this run cannot pass as a success. (Known 2026-10-14..10-28 failure mode.)');
    console.log(`::error title=HOLLOW_EXIT (${worker})::the worker's main promise never settled; the run is incomplete`);
    proc.exitCode = HOLLOW_EXIT_CODE;
  });
  return {
    settle() { settled = true; },
    get settled() { return settled; },
  };
}

/**
 * Run a worker's main promise under the guard. The caller keeps its own then/catch exit handling; this only
 * guarantees that "never settled" cannot become exit 0.
 */
export function runWorkerMain<T>(worker: string, main: () => Promise<T>): Promise<T> {
  const guard = armHollowExitGuard(worker);
  const p = main();
  p.then(() => guard.settle(), () => guard.settle());
  return p;
}
