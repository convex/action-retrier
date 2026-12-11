import { afterEach, describe, expect, test, vi } from "vitest";
import { defineSchema } from "convex/server";
import { v } from "convex/values";
import { defineTestApp } from "convex-test";
import actionRetrierTest from "../test.js";
import { ActionRetrier, type RunId, runIdValidator } from "./index.js";

const schema = defineSchema({});
const app = defineTestApp({
  schema,
  components: {
    actionRetrier: actionRetrierTest,
  },
});

let attemptTimes: number[] = [];
let failuresRemaining = 0;

const flakyAction = app.internalAction({
  args: {},
  handler: async () => {
    attemptTimes.push(Date.now());
    if (failuresRemaining > 0) {
      failuresRemaining--;
      throw new Error("boom");
    }
    return "ok";
  },
});

const startFlakyRun = app.mutation({
  args: {
    initialBackoffMs: v.optional(v.number()),
    base: v.optional(v.number()),
    maxFailures: v.optional(v.number()),
  },
  returns: runIdValidator,
  handler: async (ctx, args): Promise<RunId> => {
    const retrier = new ActionRetrier(app.components.actionRetrier, {
      initialBackoffMs: args.initialBackoffMs,
      base: args.base,
      maxFailures: args.maxFailures,
      logLevel: "ERROR",
    });
    return retrier.run(ctx, internal.fns.flakyAction, {});
  },
});

const getRunStatus = app.query({
  args: { runId: runIdValidator },
  handler: async (ctx, args) => {
    const retrier = new ActionRetrier(app.components.actionRetrier);
    return retrier.status(ctx, args.runId);
  },
});

const { api, internal, createTest } = app.defineModules({
  fns: {
    flakyAction,
    startFlakyRun,
    getRunStatus,
  },
});

describe("ActionRetrier exponential backoff", () => {
  afterEach(() => {
    vi.restoreAllMocks();
    vi.useRealTimers();
    attemptTimes = [];
    failuresRemaining = 0;
  });

  async function drainUntilComplete(
    t: ReturnType<typeof createTest>,
    runId: RunId,
  ) {
    for (let step = 0; step < 50; step++) {
      const status = await t.query(api.fns.getRunStatus, { runId });
      if (status.type === "completed") {
        // Drain any remaining idle heartbeat timers.
        await t.finishAllScheduledFunctions(vi.runAllTimers);
        return status;
      }
      await vi.advanceTimersToNextTimerAsync();
      await t.finishInProgressScheduledFunctions();
    }
    throw new Error("Timed out waiting for retrier run to complete");
  }

  test("schedules the first retry after initialBackoffMs and grows by base^numFailures", async () => {
    vi.useFakeTimers();
    // withJitter uses delay * (0.5 + Math.random()), so 0.5 gives factor 1.0
    vi.spyOn(Math, "random").mockReturnValue(0.5);

    const t = createTest();
    failuresRemaining = 2;

    const runId = await t.mutation(api.fns.startFlakyRun, {
      initialBackoffMs: 10_000,
      base: 10,
      maxFailures: 4,
    });

    const status = await drainUntilComplete(t, runId);

    expect(attemptTimes).toHaveLength(3);
    const delaysMs = attemptTimes
      .slice(1)
      .map((time, i) => time - attemptTimes[i]);
    // 1st retry: 10_000 * 10^0 = 10_000 ms; 2nd retry: 10_000 * 10^1 = 100_000 ms
    expect(delaysMs[0]).toBeGreaterThanOrEqual(10_000);
    expect(delaysMs[0]).toBeLessThan(10_100);
    expect(delaysMs[1]).toBeGreaterThanOrEqual(100_000);
    expect(delaysMs[1]).toBeLessThan(100_100);

    expect(status).toEqual({
      type: "completed",
      result: { type: "success", returnValue: "ok" },
    });
  });

  test("uses default initialBackoffMs (250ms) and base (2) for successive retries", async () => {
    vi.useFakeTimers();
    vi.spyOn(Math, "random").mockReturnValue(0.5);

    const t = createTest();
    failuresRemaining = 3;

    const runId = await t.mutation(api.fns.startFlakyRun, {
      maxFailures: 3,
    });

    const status = await drainUntilComplete(t, runId);

    expect(attemptTimes).toHaveLength(4);
    const delaysMs = attemptTimes
      .slice(1)
      .map((time, i) => time - attemptTimes[i]);
    // Expected: 250, 500, 1000 ms
    expect(delaysMs[0]).toBeGreaterThanOrEqual(250);
    expect(delaysMs[0]).toBeLessThan(300);
    expect(delaysMs[1]).toBeGreaterThanOrEqual(500);
    expect(delaysMs[1]).toBeLessThan(550);
    expect(delaysMs[2]).toBeGreaterThanOrEqual(1000);
    expect(delaysMs[2]).toBeLessThan(1050);

    expect(status).toEqual({
      type: "completed",
      result: { type: "success", returnValue: "ok" },
    });
  });
});
