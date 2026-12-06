/** A single sleep is never longer than this: 25 minutes, comfortably below the 30-minute ceiling. */
export const MAX_SINGLE_WAIT_MS = 25 * 60 * 1000;

export type Sleep = (ms: number) => Promise<void>;
export const realSleep: Sleep = (ms) =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

export interface PollOptions {
  timeoutMs: number;
  intervalMs: number;
  sleep?: Sleep;
  now?: () => number;
}

export type PollResult<T> = { done: true; value: T } | { done: false };

/**
 * Poll `check` until it yields a value or the deadline passes.
 * Each individual sleep is clamped to MAX_SINGLE_WAIT_MS and to the time remaining.
 */
export async function pollUntil<T>(check: () => Promise<T | undefined>, opts: PollOptions): Promise<PollResult<T>> {
  const sleep = opts.sleep ?? realSleep;
  const now = opts.now ?? Date.now;
  const deadline = now() + opts.timeoutMs;
  for (;;) {
    const value = await check();
    if (value !== undefined) return { done: true, value };
    const remaining = deadline - now();
    if (remaining <= 0) return { done: false };
    await sleep(Math.max(1, Math.min(opts.intervalMs, MAX_SINGLE_WAIT_MS, remaining)));
  }
}
