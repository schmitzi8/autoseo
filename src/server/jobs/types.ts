import type { JobRow } from "./queue";

export type JobContext = {
  job: JobRow;
  /** Update the job's progress JSON (shown in UIs). */
  progress: (p: Record<string, unknown>) => Promise<void>;
  /** True when the job was cancelled, timed out or is no longer owned by this attempt; long handlers should check periodically. */
  isCancelled: () => Promise<boolean>;
  log: (...args: unknown[]) => void;
};

export type JobHandler<P = Record<string, unknown>> = {
  type: string;
  /** Max jobs of this type running at once in this process. */
  concurrency?: number;
  /** Per-attempt timeout in ms (default 15 min). */
  timeoutMs?: number;
  /**
   * A timeout alone does not turn `isCancelled` true, for handlers that would lose all their work by stopping. They finish in
   * the background and are never retried in parallel.
   */
  finishAfterTimeout?: boolean;
  /** When false, failures are never retried (e.g. billed external calls). */
  retryable?: boolean;
  run: (payload: P, ctx: JobContext) => Promise<unknown>;
};

export type Schedule = {
  /** Unique name, also used as dedupe key prefix. */
  name: string;
  /** Cron expression (UTC). */
  cron: string;
  /** Called on each tick; usually enqueues jobs. */
  tick: () => Promise<void>;
};

/** Thrown by a handler to put its job back in the queue until `runAt`; not counted as an attempt. */
export class JobDeferredError extends Error {
  constructor(
    message: string,
    public runAt: Date,
  ) {
    super(message);
    this.name = "JobDeferredError";
  }
}
