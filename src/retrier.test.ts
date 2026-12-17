/// <reference types="vite/client" />
import { afterEach, expect, test, vi } from "vitest";
import { defineSchema, defineTable } from "convex/server";
import { v } from "convex/values";
import { defineTestApp } from "convex-test";
import {
  ActionRetrier,
  onCompleteValidator,
  runIdValidator,
  type RunId,
} from "./client/index.js";
import componentTest from "./test.js";

const app = defineTestApp({
  schema: defineSchema({
    completions: defineTable({ runId: v.string(), outcome: v.string() }),
  }),
  components: { actionRetrier: componentTest },
});
const retrier = new ActionRetrier(app.components.actionRetrier);
const recordAttempt = vi.fn();

const work = app.internalAction({
  args: {},
  handler: async () => {
    recordAttempt();
    // The result won't fit in the run document. Like a timeout, this
    // leaves the scheduled execution failed with no result recorded.
    return "x".repeat(1_100_000);
  },
});

const onComplete = app.internalMutation({
  args: onCompleteValidator,
  handler: async (ctx, { runId, result }) => {
    // Count only callbacks whose transaction commits.
    await ctx.db.insert("completions", { runId, outcome: result.type });
  },
});

const startRun = app.mutation({
  args: {},
  handler: async (ctx): Promise<RunId> =>
    retrier.run(
      ctx,
      internal.jobs.work,
      {},
      {
        maxFailures: 1,
        onComplete: internal.jobs.onComplete,
      },
    ),
});

const getStatus = app.query({
  args: { runId: runIdValidator },
  handler: async (ctx, { runId }) => retrier.status(ctx, runId),
});

const { api, internal, createTest } = app.defineModules({
  jobs: { work, onComplete, startRun, getStatus },
});

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

test("the heartbeat finishes a run when both attempts fail to report", async () => {
  vi.useFakeTimers();
  vi.spyOn(console, "error").mockImplementation(() => {});
  const t = createTest({ transactionLimits: true });
  const runId = await t.mutation(api.jobs.startRun, {});
  await t.finishAllScheduledFunctions(vi.runAllTimers);

  expect(recordAttempt).toHaveBeenCalledTimes(2);
  expect(await t.query(api.jobs.getStatus, { runId })).toMatchObject({
    type: "completed",
    result: { type: "failed" },
  });
  const completions = await t.run((ctx) =>
    ctx.db.query("completions").collect(),
  );
  expect(completions).toMatchObject([{ runId, outcome: "failed" }]);
});
