import { describe, expect, it } from "vitest";
import { MAX_WAIT_CEILING_S, parseConfig } from "../src/config.js";
import { MAX_SINGLE_WAIT_MS, pollUntil } from "../src/wait.js";

const THIRTY_MIN_MS = 30 * 60 * 1000;

describe("wait helpers", () => {
  it("gotcha (f): no single sleep reaches 30 minutes, whatever interval or timeout is asked for", async () => {
    let t = 0;
    const slept: number[] = [];
    const res = await pollUntil(() => Promise.resolve(undefined), {
      timeoutMs: 4 * 60 * 60 * 1000,
      intervalMs: 3 * 60 * 60 * 1000,
      now: () => t,
      sleep: (ms) => {
        slept.push(ms);
        t += ms;
        return Promise.resolve();
      },
    });
    expect(res.done).toBe(false);
    expect(slept.length).toBeGreaterThan(1);
    expect(Math.max(...slept)).toBeLessThanOrEqual(MAX_SINGLE_WAIT_MS);
    expect(MAX_SINGLE_WAIT_MS).toBeLessThan(THIRTY_MIN_MS);
  });

  it("gotcha (f): config refuses a max_wait_s of 30 minutes or more", () => {
    expect(MAX_WAIT_CEILING_S * 1000).toBeLessThan(THIRTY_MIN_MS);
    expect(() => parseConfig("max_wait_s: 1800")).toThrow(/max_wait_s/);
    expect(parseConfig("max_wait_s: 1500").max_wait_s).toBe(1500);
  });

  it("returns as soon as the check yields a value", async () => {
    let n = 0;
    const res = await pollUntil(() => Promise.resolve(++n === 3 ? "ready" : undefined), { timeoutMs: 1000, intervalMs: 1, sleep: () => Promise.resolve() });
    expect(res).toEqual({ done: true, value: "ready" });
  });
});
