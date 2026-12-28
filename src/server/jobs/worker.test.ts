import { afterAll, afterEach, describe, expect, it, vi } from "vitest";
import { eq, like } from "drizzle-orm";
import { db, rawSql } from "@/server/db/client";
import { jobs } from "@/server/db/schema";
import { defineJob, getHandlers } from "./define";
import { cancelJob, claimJobs, enqueueJob, getJob, type JobRow } from "./queue";
import { hashName, pollOnce, runOne, runTick, STOP_GRACE_MS } from "./worker";
import type { JobHandler } from "./types";

vi.mock("@/server/settings", () => ({ getSetting: async () => ({ jobConcurrency: 6 }) }));
// Only the handlers defined here: polling must never pick up other jobs of a shared dev database.
vi.mock("./registry", () => ({}));

const prefix = `test.worker.${Date.now().toString(36)}`;
let n = 0;

function handler(run: JobHandler["run"], opts: Partial<JobHandler> = {}) {
  return defineJob({ type: `${prefix}.${n++}`, run, ...opts }).type;
}

async function claim(type: string): Promise<JobRow> {
  await enqueueJob(type, {});
  const [job] = await claimJobs("test-worker", [type], 1);
  return job!;
}

function gate() {
  let open!: () => void;
  const wait = new Promise<void>((resolve) => (open = resolve));
  return { open, wait };
}

afterEach(() => {
  vi.restoreAllMocks();
  for (const type of getHandlers().keys()) if (type.startsWith(prefix)) getHandlers().delete(type);
});
afterAll(async () => {
  await db.delete(jobs).where(like(jobs.type, `${prefix}.%`));
});

describe("pollOnce", () => {
  it("starts only as many jobs as the type has free slots", async () => {
    const hold = gate();
    let running = 0;
    const type = handler(
      async () => {
        running++;
        await hold.wait;
      },
      { concurrency: 4 },
    );
    for (let i = 0; i < 3; i++) await enqueueJob(type, {});
    await pollOnce();
    expect(running).toBe(3);
    for (let i = 0; i < 5; i++) await enqueueJob(type, {});
    await pollOnce();
    expect(running).toBe(4);
    await pollOnce();
    expect(running).toBe(4);
    hold.open();
    await vi.waitFor(async () => {
      const rows = await db.select({ status: jobs.status }).from(jobs).where(eq(jobs.type, type));
      expect(rows.filter((r) => r.status === "succeeded")).toHaveLength(4);
    });
  });
});

describe("runOne", () => {
  it.each(["fails", "succeeds"])("keeps a cancelled job cancelled when its handler %s afterwards", async (outcome) => {
    const type = handler(async (_p, ctx) => {
      await cancelJob(ctx.job.id);
      expect(await ctx.isCancelled()).toBe(true);
      if (outcome === "fails") throw new Error("boom");
    });
    const job = await claim(type);
    await runOne(job);
    expect(await getJob(job.id)).toMatchObject({ status: "cancelled", lastError: null });
  });

  it("does not let an old attempt touch the job once it was claimed again", async () => {
    const hold = gate();
    const type = handler(async (_p, ctx) => {
      await hold.wait;
      await ctx.progress({ from: "old attempt" });
      throw new Error("old attempt");
    });
    const old = await claim(type);
    const oldRun = runOne(old);
    // Cancelled and retried from the admin panel: same worker, same attempt number.
    await db.update(jobs).set({ status: "queued", attempts: 0, lockedBy: null }).where(eq(jobs.id, old.id));
    const [next] = await claimJobs("test-worker", [type], 1);
    expect(next).toMatchObject({ id: old.id, attempts: old.attempts });
    hold.open();
    await oldRun;
    expect(await getJob(old.id)).toMatchObject({ status: "running", lockedBy: next!.lockedBy, progress: null, lastError: null });
  });

  it.each([false, true])("retries a timed-out job only after its handler has stopped (finishAfterTimeout: %s)", async (finishAfterTimeout) => {
    const hold = gate();
    let sawCancel: boolean | null = null;
    const type = handler(
      async (_p, ctx) => {
        await hold.wait;
        sawCancel = await ctx.isCancelled();
      },
      { timeoutMs: 10, finishAfterTimeout },
    );
    const job = await claim(type);
    const run = runOne(job);
    await new Promise((r) => setTimeout(r, 100));
    expect(await getJob(job.id)).toMatchObject({ status: "running", lockedBy: job.lockedBy });
    hold.open();
    await run;
    expect(sawCancel).toBe(!finishAfterTimeout);
    expect(await getJob(job.id)).toMatchObject({ status: "queued", lastError: "Timed out after 0s" });
  });

  it("still reports a real cancellation after the timeout with finishAfterTimeout", async () => {
    const hold = gate();
    let sawCancel: boolean | null = null;
    const type = handler(
      async (_p, ctx) => {
        await hold.wait;
        sawCancel = await ctx.isCancelled();
      },
      { timeoutMs: 10, finishAfterTimeout: true },
    );
    const job = await claim(type);
    const run = runOne(job);
    await new Promise((r) => setTimeout(r, 100));
    await cancelJob(job.id);
    hold.open();
    await run;
    expect(sawCancel).toBe(true);
    expect(await getJob(job.id)).toMatchObject({ status: "cancelled" });
  });

  it("gives up on a handler that never stops and does not retry it", async () => {
    let isCancelled!: () => Promise<boolean>;
    const type = handler(
      (_p, ctx) => {
        isCancelled = ctx.isCancelled;
        return new Promise(() => {});
      },
      { timeoutMs: 10, finishAfterTimeout: true },
    );
    const job = await claim(type);
    // Shorten only the grace period (fake timers would also stop the database driver's own timers).
    const realSetTimeout = globalThis.setTimeout;
    vi.spyOn(globalThis, "setTimeout").mockImplementation(((fn: () => void, ms?: number) =>
      realSetTimeout(fn, ms === STOP_GRACE_MS ? 10 : ms)) as typeof setTimeout);
    await runOne(job);
    const row = await getJob(job.id);
    expect(row).toMatchObject({ status: "failed", attempts: 1 });
    expect(row!.lastError).toContain("did not stop");
    expect(await isCancelled()).toBe(false);
    // Retried from the admin panel: the old attempt has to stop.
    await db.update(jobs).set({ status: "queued" }).where(eq(jobs.id, job.id));
    expect(await isCancelled()).toBe(true);
  });
});

describe("runTick", () => {
  it.each(["succeeds", "fails"])("releases the schedule lock on its own connection when the tick %s", async (outcome) => {
    const name = `${prefix}.tick.${outcome}`;
    const lockId = hashName(name);
    const others: Awaited<ReturnType<typeof rawSql.reserve>>[] = [];
    const tryLock = async (conn: (typeof others)[number]) => {
      const [row] = await conn`SELECT pg_try_advisory_lock(${lockId}) AS locked`;
      if (row!.locked) await conn`SELECT pg_advisory_unlock(${lockId})`;
      return row!.locked as boolean;
    };
    let during: boolean[] = [];
    await runTick({
      name,
      cron: "* * * * *",
      tick: async () => {
        // Takes every idle pool connection, so an unlock through the pool would run on another one than the lock.
        others.push(...(await Promise.all(Array.from({ length: 8 }, () => rawSql.reserve()))));
        during = await Promise.all(others.map(tryLock));
        if (outcome === "fails") throw new Error("tick failed");
      },
    });
    const after: boolean[] = [];
    for (const conn of others) after.push(await tryLock(conn));
    for (const conn of others) conn.release();
    expect(during).toEqual(Array(8).fill(false));
    expect(after).toEqual(Array(8).fill(true));
  });

  it("returns when the lock's connection is lost during the tick", async () => {
    const name = `${prefix}.tick.lost`;
    const ran: number[] = [];
    const tick = async (kill: boolean) => {
      ran.push(1);
      if (!kill) return;
      // A one-argument advisory lock stores the bigint key split into classid (high) and objid (low).
      const killed = await rawSql`
        SELECT pg_terminate_backend(pid) FROM pg_locks
        WHERE locktype = 'advisory' AND ((classid::bigint << 32) | objid::bigint) = ${hashName(name)}::bigint AND pid <> pg_backend_pid()`;
      expect(killed).toHaveLength(1);
      await new Promise((r) => setTimeout(r, 50));
    };
    await runTick({ name, cron: "* * * * *", tick: () => tick(true) });
    await runTick({ name, cron: "* * * * *", tick: () => tick(false) });
    expect(ran).toHaveLength(2);
  });
});
