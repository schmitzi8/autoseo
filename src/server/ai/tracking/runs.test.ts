import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import { db } from "@/server/db/client";
import { aiRuns, jobs, projects, prompts, workspaces } from "@/server/db/schema";
import { finishTask, startTrackingRun } from "./runs";

const state = vi.hoisted(() => ({ finished: [] as string[], onEnqueued: null as null | ((n: number, runId: string) => Promise<void>), n: 0 }));
vi.mock("@/server/webhooks/emitters", () => ({ afterTrackingRunFinished: async (runId: string) => void state.finished.push(runId) }));
vi.mock("@/server/ai/engines", async (orig) => ({
  ...(await orig<typeof import("@/server/ai/engines")>()),
  getEngineAvailability: async () => [{ id: "chatgpt", configured: true, provider: "openai", reason: "" }],
}));
vi.mock("@/server/usage", async (orig) => ({ ...(await orig<typeof import("@/server/usage")>()), assertBudget: async () => {} }));
// Lets a test act as a fast worker right after each job became available.
vi.mock("@/server/jobs/queue", async (orig) => {
  const actual = await orig<typeof import("@/server/jobs/queue")>();
  return {
    ...actual,
    enqueueJob: async (...args: Parameters<typeof actual.enqueueJob>) => {
      // Due far in the future, so a dev server on the same database never sends these to a real AI provider.
      const [type, payload, opts] = args;
      const job = await actual.enqueueJob(type, payload, { ...opts, runAt: new Date(Date.now() + 86_400_000) });
      if (job) await state.onEnqueued?.(++state.n, String(payload?.runId));
      return job;
    },
  };
});

const tag = `runs${Date.now().toString(36)}`;
let workspaceId = "";
let projectId = "";

beforeAll(async () => {
  const [ws] = await db.insert(workspaces).values({ name: tag, slug: tag }).returning({ id: workspaces.id });
  workspaceId = ws!.id;
  const [p] = await db
    .insert(projects)
    .values({ workspaceId, name: tag, domain: "example.com", engines: ["chatgpt"] })
    .returning({ id: projects.id });
  projectId = p!.id;
  await db.insert(prompts).values(["one", "two", "three"].map((text) => ({ projectId, text, country: "DE", language: "de" })));
});

beforeEach(async () => {
  Object.assign(state, { finished: [], onEnqueued: null, n: 0 });
  await db.delete(jobs).where(eq(jobs.projectId, projectId));
});

afterAll(async () => {
  await db.delete(jobs).where(eq(jobs.projectId, projectId));
  await db.delete(projects).where(eq(projects.id, projectId));
  await db.delete(workspaces).where(eq(workspaces.id, workspaceId));
});

const getRun = async (id: string) => (await db.select().from(aiRuns).where(eq(aiRuns.id, id)))[0]!;

describe("startTrackingRun", () => {
  it("does not finish the run while tasks are still being queued", async () => {
    state.onEnqueued = async (n, runId) => {
      if (n === 1) await finishTask(runId, true, 0);
      expect(state.finished).toEqual([]);
      expect(await getRun(runId)).toMatchObject({ status: "running", finishedAt: null });
    };
    const { runId, tasks } = await startTrackingRun({ projectId, trigger: "manual" });
    expect(tasks).toBe(3);
    expect(await getRun(runId)).toMatchObject({ status: "running", totalTasks: 3, doneTasks: 1, finishedAt: null });

    await finishTask(runId, true, 0);
    expect(state.finished).toEqual([]);
    await finishTask(runId, false, 0, "boom");
    expect(state.finished).toEqual([runId]);
    expect(await getRun(runId)).toMatchObject({ status: "partial", doneTasks: 2, failedTasks: 1 });
  });

  it("lets the queued tasks finish the run when planning fails half-way", async () => {
    let runId = "";
    state.onEnqueued = async (n, id) => {
      runId = id;
      if (n === 3) throw new Error("database gone");
    };
    await expect(startTrackingRun({ projectId, trigger: "manual" })).rejects.toThrow("database gone");
    await finishTask(runId, true, 0);
    expect(state.finished).toEqual([]);
    await finishTask(runId, true, 0);
    expect(state.finished).toEqual([runId]);
  });

  it("finishes the run once when every task was done before the count was stored", async () => {
    state.onEnqueued = (_n, runId) => finishTask(runId, true, 0);
    const { runId } = await startTrackingRun({ projectId, trigger: "manual" });
    expect(state.finished).toEqual([runId]);
    const run = await getRun(runId);
    expect(run).toMatchObject({ status: "completed", totalTasks: 3, doneTasks: 3 });
    expect(run.finishedAt).toBeInstanceOf(Date);
  });
});
