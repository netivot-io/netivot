import { NetivotClient } from "./client.js";

export interface PolledTask {
  taskId: string;
  taskToken: string;
  executionId: string;
  stateName: string;
  payload: Record<string, unknown>;
  traceparent?: string;
}

export interface TaskWorkerOptions {
  queueName: string;
  workerId: string;
  tenantId?: string;
  leaseMs?: number;
  heartbeatIntervalMs?: number;
  pollIntervalMs?: number;
  maxPollIntervalMs?: number;
  concurrency?: number;
  shutdownGraceMs?: number;
  onError?: (err: unknown) => void;
}

export type TaskHandler = (task: PolledTask, signal: AbortSignal) => Promise<Record<string, unknown>>;

export class TaskWorker {
  private controller?: AbortController;
  private runningPromise?: Promise<void>;
  private readonly inFlight = new Set<Promise<void>>();
  private readonly activeTaskControllers = new Set<AbortController>();

  constructor(
    private readonly client: NetivotClient,
    private readonly options: TaskWorkerOptions,
    private readonly handler: TaskHandler
  ) {
    if (!options.queueName?.trim()) throw new Error("queueName must not be blank");
    if (!options.workerId?.trim()) throw new Error("workerId must not be blank");
  }

  start(): void {
    if (this.runningPromise) return;
    this.controller = new AbortController();
    this.runningPromise = this.loop(this.controller).finally(() => {
      this.runningPromise = undefined;
    });
  }

  async stop(): Promise<void> {
    this.controller?.abort();
    await this.runningPromise;
  }

  private async loop(controller: AbortController): Promise<void> {
    const leaseMs = Math.max(100, this.options.leaseMs ?? 30_000);
    const heartbeatMs = this.options.heartbeatIntervalMs ?? Math.max(50, Math.floor(leaseMs / 3));
    const basePollMs = Math.max(10, this.options.pollIntervalMs ?? 250);
    const maxPollMs = Math.max(basePollMs, this.options.maxPollIntervalMs ?? Math.max(basePollMs * 8, 2_000));
    const concurrency = Math.max(1, this.options.concurrency ?? 1);
    const shutdownGraceMs = Math.max(100, this.options.shutdownGraceMs ?? 10_000);

    let currentBackoffMs = basePollMs;

    while (!controller.signal.aborted) {
      // 1. Backpressure: wait for a concurrency slot BEFORE polling a lease.
      while (this.inFlight.size >= concurrency && !controller.signal.aborted) {
        await Promise.race(this.inFlight);
      }
      if (controller.signal.aborted) break;

      try {
        const res = await this.client.pollTask(this.options.queueName, this.options.workerId, leaseMs, {
          tenantId: this.options.tenantId,
          signal: controller.signal,
        });
        if (!res.found) {
          await delayWithJitter(currentBackoffMs, controller.signal);
          currentBackoffMs = Math.min(maxPollMs, currentBackoffMs * 2);
          continue;
        }

        currentBackoffMs = basePollMs;
        const task: PolledTask = {
          taskId: String(res.task_id ?? ""),
          taskToken: String(res.task_token ?? ""),
          executionId: String(res.execution_id ?? ""),
          stateName: String(res.state_name ?? ""),
          payload: res.payload ?? {},
          traceparent: res.traceparent,
        };

        const execPromise = this.runSingleTask(task, leaseMs, heartbeatMs).finally(() => {
          this.inFlight.delete(execPromise);
        });
        this.inFlight.add(execPromise);
      } catch (err) {
        if (controller.signal.aborted) break;
        this.options.onError?.(err);
        await delayWithJitter(currentBackoffMs, controller.signal);
        currentBackoffMs = Math.min(maxPollMs, currentBackoffMs * 2);
      }
    }

    // Graceful drain with grace period before force-aborting active task handlers.
    if (this.inFlight.size > 0) {
      const drainTimer = new AbortController();
      await Promise.race([
        Promise.allSettled(this.inFlight),
        delay(shutdownGraceMs, drainTimer.signal),
      ]);
      drainTimer.abort();
      if (this.inFlight.size > 0) {
        for (const tc of this.activeTaskControllers) tc.abort();
        await Promise.allSettled(this.inFlight);
      }
    }
  }

  private async runSingleTask(task: PolledTask, leaseMs: number, heartbeatMs: number): Promise<void> {
    const taskController = new AbortController();
    const hbController = new AbortController();
    this.activeTaskControllers.add(taskController);

    let hbStopped = false;
    let leaseLost = false;
    let hbTimer: ReturnType<typeof setTimeout> | undefined;
    let consecutiveHbFailures = 0;
    let lastRenewedAt = performance.now();
    const leaseWindowMs = Math.max(heartbeatMs, leaseMs - heartbeatMs);

    const scheduleHeartbeat = () => {
      if (hbStopped || taskController.signal.aborted) return;
      hbTimer = setTimeout(async () => {
        if (hbStopped || taskController.signal.aborted) return;
        try {
          const res = await this.client.heartbeatTask(task.taskId, task.taskToken, leaseMs, {
            tenantId: this.options.tenantId,
            traceparent: task.traceparent,
            signal: hbController.signal,
          });
          consecutiveHbFailures = 0;
          if (!res.renewed) {
            leaseLost = true;
            taskController.abort(new Error("Task lease lost (renewed=false)"));
            return;
          }
          lastRenewedAt = performance.now();
        } catch (err) {
          if (hbStopped || taskController.signal.aborted) return;
          this.options.onError?.(err);
          consecutiveHbFailures++;
          if (consecutiveHbFailures >= 2 || performance.now() - lastRenewedAt >= leaseWindowMs) {
            leaseLost = true;
            taskController.abort(err);
            return;
          }
        }
        scheduleHeartbeat();
      }, heartbeatMs);
    };
    scheduleHeartbeat();

    let handlerResult: Record<string, unknown>;
    try {
      handlerResult = await this.handler(task, taskController.signal);
    } catch (err) {
      hbStopped = true;
      hbController.abort();
      if (hbTimer) clearTimeout(hbTimer);
      this.activeTaskControllers.delete(taskController);
      if (leaseLost) return;
      const msg = err instanceof Error ? err.message : String(err);
      try {
        await this.client.failTask(task.taskId, task.taskToken, msg, {
          tenantId: this.options.tenantId,
          traceparent: task.traceparent,
        });
      } catch (failErr) {
        this.options.onError?.(failErr);
      }
      return;
    }

    hbStopped = true;
    hbController.abort();
    if (hbTimer) clearTimeout(hbTimer);
    this.activeTaskControllers.delete(taskController);

    // Isolated from handler try/catch: network error on completeTask must NEVER call failTask.
    try {
      await this.client.completeTask(task.taskId, task.taskToken, handlerResult, {
        tenantId: this.options.tenantId,
        traceparent: task.traceparent,
      });
    } catch (completeErr) {
      this.options.onError?.(completeErr);
    }
  }
}

function delayWithJitter(maxMs: number, signal: AbortSignal): Promise<void> {
  const ms = maxMs > 0 ? Math.floor(Math.random() * (maxMs + 1)) : 0;
  return delay(ms, signal);
}

function delay(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted || ms <= 0) {
      resolve();
      return;
    }
    const t = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(t);
      resolve();
    };
    signal.addEventListener("abort", onAbort, { once: true });
  });
}
