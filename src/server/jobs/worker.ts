import "server-only";
import os from "node:os";
import { Cron } from "croner";
import { rawSql } from "@/server/db/client";
import { getSetting } from "@/server/settings";
import { claimJobs, completeJob, deferJob, failJob, getJob, heartbeatJob, ownsJob, recoverStaleJobs, setJobProgress, type JobRow } from "./queue";
import { getHandlers, getSchedules } from "./define";
import { JobDeferredError, type Schedule } from "./types";
import "./registry";

const WORKER_ID = `${os.hostname()}:${process.pid}`;
const running = new Map<string, number>(); // type → count
let started = false;
let stopping = false;

/** How long a timed-out handler may take to stop before its slot is given up. */
export const STOP_GRACE_MS = 5 * 60_000;

/** Resolves true once `work` settles (either way), false after `ms`. */
function settlesWithin(work: Promise<unknown>, ms: number): Promise<boolean> {
  return new Promise((resolve) => {
    const timer = setTimeout(() => resolve(false), ms);
    const settled = () => {
      clearTimeout(timer);
      resolve(true);
    };
    work.then(settled, settled);
  });
}

export async function runOne(job: JobRow) {
  const handler = getHandlers().get(job.type);
  if (!handler) {
    await failJob(job, new Error(`No handler registered for job type "${job.type}"`), false);
    return;
  }
  running.set(job.type, (running.get(job.type) ?? 0) + 1);
  const started = Date.now();
  const timeoutMs = handler.timeoutMs ?? 15 * 60_000;
  let timedOut = false;
  let gaveUp = false;
  let retryable = handler.retryable !== false;
  // Heartbeat: keeps `locked_at` fresh so stale-job recovery only picks up jobs whose worker died.
  const heartbeat = setInterval(() => {
    void heartbeatJob(job).catch(() => {});
  }, 60_000);
  try {
    const work = handler.run(job.payload as never, {
      job,
      progress: (p) => setJobProgress(job, p),
      isCancelled: async () => {
        if (timedOut && !handler.finishAfterTimeout) return true;
        if (await ownsJob(job)) return false;
        // Given up on: the job is "failed" because of the timeout, not because somebody stopped or retried it.
        return !(gaveUp && (await getJob(job.id))?.status === "failed");
      },
      log: (...args) => console.info(`[job:${job.type}:${job.id}]`, ...args),
    });
    if (!(await settlesWithin(work, timeoutMs))) {
      timedOut = true;
      const message = `Timed out after ${Math.round(timeoutMs / 1000)}s`;
      // The handler may still write: keep the job and its slot until it has stopped, so a retry can't overlap.
      if (await settlesWithin(work, STOP_GRACE_MS)) throw new Error(message);
      gaveUp = true;
      retryable = false;
      throw new Error(`${message} and did not stop — not retried because it may still be writing`);
    }
    await completeJob(job, await work);
    console.info(`[jobs] ✓ ${job.type} ${job.id} (${Date.now() - started}ms)`);
  } catch (err) {
    if (err instanceof JobDeferredError) {
      console.info(`[jobs] ↻ ${job.type} ${job.id} waits until ${err.runAt.toISOString()}: ${err.message}`);
      await deferJob(job, err.runAt, err.message);
      return;
    }
    console.error(`[jobs] ✗ ${job.type} ${job.id}:`, err instanceof Error ? err.message : err);
    await failJob(job, err, retryable);
  } finally {
    clearInterval(heartbeat);
    running.set(job.type, Math.max(0, (running.get(job.type) ?? 1) - 1));
  }
}

export async function pollOnce() {
  const limits = await getSetting("limits");
  const totalRunning = [...running.values()].reduce((a, b) => a + b, 0);
  // One job per claim: the per-type limits are checked again before each one starts.
  for (let free = limits.jobConcurrency - totalRunning; free > 0; free--) {
    const types: string[] = [];
    for (const [type, h] of getHandlers()) {
      if ((running.get(type) ?? 0) < (h.concurrency ?? 2)) types.push(type);
    }
    const [job] = await claimJobs(WORKER_ID, types, 1);
    if (!job) return;
    void runOne(job);
  }
}

async function loop() {
  while (!stopping) {
    try {
      await pollOnce();
    } catch (err) {
      console.error("[jobs] poll error", err);
    }
    await new Promise((r) => setTimeout(r, 1000));
  }
}

/** Runs one tick. Only one process runs schedules (advisory lock), so replicas don't double-enqueue. */
export async function runTick(schedule: Schedule) {
  try {
    // Held by a transaction: released on the connection that took it, also when that connection is lost.
    await rawSql.begin(async (tx) => {
      const [lock] = await tx`SELECT pg_try_advisory_xact_lock(${hashName(schedule.name)}) AS locked`;
      if (lock?.locked) await schedule.tick();
    });
  } catch (err) {
    console.error(`[scheduler] ${schedule.name} failed`, err);
  }
}

function startScheduler() {
  for (const schedule of getSchedules().values()) {
    new Cron(schedule.cron, { timezone: "UTC", protect: true }, () => runTick(schedule));
  }
  console.info(`[scheduler] ${getSchedules().size} schedules active`);
}

export function hashName(name: string): number {
  let h = 0;
  for (let i = 0; i < name.length; i++) h = (Math.imul(31, h) + name.charCodeAt(i)) | 0;
  return h;
}

export async function startWorker() {
  if (started) return;
  started = true;
  await recoverStaleJobs(5 * 60_000).catch(() => {});
  setInterval(() => void recoverStaleJobs(5 * 60_000).catch(() => {}), 2 * 60_000);
  startScheduler();
  void loop();
  console.info(`[jobs] worker ${WORKER_ID} started with ${getHandlers().size} handlers`);
  const stop = () => {
    stopping = true;
  };
  process.once("SIGTERM", stop);
  process.once("SIGINT", stop);
}
