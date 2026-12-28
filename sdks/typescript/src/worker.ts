import { NetivotClient } from "./client.js";

export interface PolledTask {
  taskId: string;
  taskToken: string;
  executionId: string;
  stateName: string;
  payload: Record<string, unknown>;
}

export interface TaskWorkerOptions {
  queueName: string;
  workerId: string;
  tenantId?: string;
  leaseMs?: number;
  heartbeatIntervalMs?: number;
  pollIntervalMs?: number;
}

export type TaskHandler = (task: PolledTask, signal: AbortSignal) => Promise<Record<string, unknown>>;

export class TaskWorker {
  private readonly controller = new AbortController();
  private runningPromise?: Promise<void>;

  constructor(
    private readonly client: NetivotClient,
    private readonly options: TaskWorkerOptions,
    private readonly handler: TaskHandler
  ) {}

  start(): void {
    if (this.runningPromise) return;
    this.runningPromise = this.loop();
  }

  async stop(): Promise<void> {
    this.controller.abort();
    await this.runningPromise;
  }

  private async loop(): Promise<void> {
    const leaseMs = this.options.leaseMs ?? 30_000;
    const heartbeatMs = this.options.heartbeatIntervalMs ?? Math.max(50, Math.floor(leaseMs / 3));
    const pollIntervalMs = this.options.pollIntervalMs ?? 250;
    const reqOpts = { tenantId: this.options.tenantId, signal: this.controller.signal };

    while (!this.controller.signal.aborted) {
      try {
        const res = await this.client.pollTask(this.options.queueName, this.options.workerId, leaseMs, reqOpts);
        if (!res.found) {
          await delay(pollIntervalMs, this.controller.signal);
          continue;
        }
        const task: PolledTask = {
          taskId: String(res.task_id ?? ""),
          taskToken: String(res.task_token ?? ""),
          executionId: String(res.execution_id ?? ""),
          stateName: String(res.state_name ?? ""),
          payload: (res.payload as Record<string, unknown>) ?? {},
        };

        const hbTimer = setInterval(() => {
          void this.client.heartbeatTask(task.taskId, task.taskToken, leaseMs, reqOpts).catch(() => {});
        }, heartbeatMs);

        try {
          const result = await this.handler(task, this.controller.signal);
          await this.client.completeTask(task.taskId, task.taskToken, result, { tenantId: this.options.tenantId });
        } catch (err) {
          const msg = err instanceof Error ? err.message : String(err);
          await this.client.failTask(task.taskId, task.taskToken, msg, { tenantId: this.options.tenantId });
        } finally {
          clearInterval(hbTimer);
        }
      } catch {
        if (this.controller.signal.aborted) break;
        await delay(pollIntervalMs, this.controller.signal);
      }
    }
  }
}

function delay(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) { resolve(); return; }
    const t = setTimeout(() => { signal.removeEventListener("abort", onAbort); resolve(); }, ms);
    const onAbort = () => { clearTimeout(t); resolve(); };
    signal.addEventListener("abort", onAbort, { once: true });
  });
}
