import {
  ExecutionDetails,
  ExecutionSnapshot,
  NetivotClientOptions,
  PollTaskResponse,
  QueryWorkflowResponse,
  RequestOptions,
  ResumeExecutionOptions,
  RetryPolicy,
  StartExecutionOptions,
  TERMINAL_EXECUTION_STATUSES,
  Tenant,
  TenantStatus,
  WorkflowSummary,
} from "./models.js";

export class NetivotApiError extends Error {
  constructor(
    public readonly statusCode: number,
    public readonly errorCode: string,
    message: string
  ) {
    super(`[${statusCode}] ${errorCode}: ${message}`);
    this.name = "NetivotApiError";
  }

  isConflict(): boolean {
    return this.statusCode === 409;
  }

  isRetryable(): boolean {
    return (
      this.statusCode === 429 ||
      this.statusCode === 502 ||
      this.statusCode === 503 ||
      this.statusCode === 504 ||
      (this.statusCode === 409 && this.errorCode === "OPTIMISTIC_LOCK_CONFLICT")
    );
  }
}

export class NetivotClient {
  private readonly baseUrl: string;
  private readonly tenantId: string;
  private readonly bearerToken?: string;
  private readonly timeoutMs: number;
  private readonly maxResponseBytes: number;
  private readonly retryPolicy: Required<RetryPolicy>;
  private readonly fetchFn: typeof fetch;

  constructor(options: NetivotClientOptions) {
    this.baseUrl = requireNonBlank(options.baseUrl, "baseUrl").replace(/\/+$/, "");
    this.tenantId = nonBlankOrDefault(options.tenantId, "default");
    this.bearerToken = options.bearerToken;
    this.timeoutMs = options.timeoutMs ?? 15_000;
    this.maxResponseBytes = options.maxResponseBytes ?? 10 * 1024 * 1024;
    this.retryPolicy = {
      maxAttempts: Math.max(1, options.retryPolicy?.maxAttempts ?? 3),
      baseDelayMs: options.retryPolicy?.baseDelayMs ?? 100,
      maxDelayMs: options.retryPolicy?.maxDelayMs ?? 2_000,
    };
    this.fetchFn = options.fetchFn ?? fetch;
  }

  async startExecution(
    workflowName: string,
    payload: Record<string, unknown>,
    options: StartExecutionOptions = {}
  ): Promise<ExecutionSnapshot> {
    const safeWorkflow = encodeURIComponent(requireNonBlank(workflowName, "workflowName"));
    const headers: Record<string, string> = {
      "Idempotency-Key": nonBlankOrDefault(options.idempotencyKey, crypto.randomUUID()),
      "X-Correlation-Id": nonBlankOrDefault(options.correlationId, crypto.randomUUID()),
      "X-Tenant-Id": nonBlankOrDefault(options.tenantId, this.tenantId),
    };
    if (options.traceId?.trim()) headers["X-Trace-Id"] = options.traceId;
    if (options.traceparent?.trim()) headers["traceparent"] = options.traceparent;

    return this.requestJson<ExecutionSnapshot>(
      "POST",
      `/v1/workflows/${safeWorkflow}/executions`,
      payload,
      headers,
      options.signal
    );
  }

  async resumeExecution(
    correlationId: string,
    event: string,
    data: Record<string, unknown> = {},
    options: ResumeExecutionOptions = {}
  ): Promise<ExecutionSnapshot> {
    const safeCorr = encodeURIComponent(requireNonBlank(correlationId, "correlationId"));
    const safeEvent = requireNonBlank(event, "event");
    const headers: Record<string, string> = {
      "Idempotency-Key": nonBlankOrDefault(options.idempotencyKey, crypto.randomUUID()),
      "X-Tenant-Id": nonBlankOrDefault(options.tenantId, this.tenantId),
    };
    if (options.traceId?.trim()) headers["X-Trace-Id"] = options.traceId;
    if (options.traceparent?.trim()) headers["traceparent"] = options.traceparent;

    return this.requestJson<ExecutionSnapshot>(
      "POST",
      `/v1/workflows/resume/${safeCorr}`,
      { event: safeEvent, data },
      headers,
      options.signal
    );
  }

  async getExecution(executionId: string, options: RequestOptions = {}): Promise<ExecutionDetails> {
    const safeId = encodeURIComponent(requireNonBlank(executionId, "executionId"));
    const headers: Record<string, string> = {
      "X-Tenant-Id": nonBlankOrDefault(options.tenantId, this.tenantId),
    };
    if (options.traceId?.trim()) headers["X-Trace-Id"] = options.traceId;
    if (options.traceparent?.trim()) headers["traceparent"] = options.traceparent;

    return this.requestJson<ExecutionDetails>(
      "GET",
      `/v1/executions/${safeId}`,
      undefined,
      headers,
      options.signal
    );
  }

  async waitForCompletion(
    executionId: string,
    timeoutMs = 30_000,
    options: RequestOptions = {}
  ): Promise<ExecutionDetails> {
    const deadline = Date.now() + timeoutMs;
    let interval = 100;
    while (true) {
      const details = await this.getExecution(executionId, options);
      if (TERMINAL_EXECUTION_STATUSES.has(details.execution.status)) {
        return details;
      }
      const remaining = deadline - Date.now();
      if (remaining <= 0) {
        throw new NetivotApiError(
          408,
          "POLL_TIMEOUT",
          `Execution '${executionId}' did not complete within ${timeoutMs}ms`
        );
      }
      const jitter = Math.floor(Math.random() * Math.max(1, interval / 2));
      await sleep(Math.min(remaining, interval + jitter), options.signal);
      interval = Math.min(1_000, interval * 2);
    }
  }

  async listWorkflows(options: RequestOptions = {}): Promise<WorkflowSummary[]> {
    return this.requestJson<WorkflowSummary[]>("GET", "/v1/workflows", undefined, {}, options.signal);
  }

  async forceCompensate(
    executionId: string,
    reason = "Manual compensation",
    options: RequestOptions = {}
  ): Promise<ExecutionSnapshot> {
    const safeId = encodeURIComponent(requireNonBlank(executionId, "executionId"));
    return this.requestJson<ExecutionSnapshot>(
      "POST",
      `/v1/admin/executions/${safeId}/compensate`,
      { reason },
      { "Idempotency-Key": crypto.randomUUID() },
      options.signal
    );
  }

  async retryExecution(executionId: string, options: RequestOptions = {}): Promise<ExecutionSnapshot> {
    const safeId = encodeURIComponent(requireNonBlank(executionId, "executionId"));
    return this.requestJson<ExecutionSnapshot>(
      "POST",
      `/v1/admin/executions/${safeId}/retry`,
      undefined,
      { "Idempotency-Key": crypto.randomUUID() },
      options.signal
    );
  }

  async listTenants(options: RequestOptions = {}): Promise<Tenant[]> {
    return this.requestJson<Tenant[]>("GET", "/v1/admin/tenants", undefined, {}, options.signal);
  }

  async createTenant(
    id: string,
    name: string,
    metadata: Record<string, unknown> = {},
    options: RequestOptions = {}
  ): Promise<Tenant> {
    requireNonBlank(id, "id");
    requireNonBlank(name, "name");
    return this.requestJson<Tenant>(
      "POST",
      "/v1/admin/tenants",
      { id, name, metadata },
      {},
      options.signal
    );
  }

  async updateTenantStatus(
    tenantId: string,
    status: TenantStatus,
    options: RequestOptions = {}
  ): Promise<Tenant> {
    const safeTenant = encodeURIComponent(requireNonBlank(tenantId, "tenantId"));
    return this.requestJson<Tenant>(
      "PATCH",
      `/v1/admin/tenants/${safeTenant}/status`,
      { status },
      {},
      options.signal
    );
  }

  async pollTask(
    queueName: string,
    workerId: string,
    leaseMs = 30000,
    options: RequestOptions = {}
  ): Promise<PollTaskResponse> {
    const safeQueue = requireNonBlank(queueName, "queueName");
    const safeWorker = requireNonBlank(workerId, "workerId");
    const effectiveLease = leaseMs > 0 ? leaseMs : 30000;
    // PollTask claims a lease; never auto-retry on lost response to avoid double-claiming.
    return this.requestJson<PollTaskResponse>(
      "POST",
      "/v1/tasks/poll",
      { queue_name: safeQueue, worker_id: safeWorker, lease_ms: effectiveLease },
      this.buildHeaders(options),
      options.signal,
      true
    );
  }

  async completeTask(
    taskId: string,
    taskToken: string,
    result: Record<string, unknown> = {},
    options: RequestOptions = {}
  ): Promise<ExecutionSnapshot> {
    const safeId = requireNonBlank(taskId, "taskId");
    const safeToken = requireNonBlank(taskToken, "taskToken");
    return this.requestJson<ExecutionSnapshot>(
      "POST",
      `/v1/tasks/${encodeURIComponent(safeId)}/complete`,
      { task_token: safeToken, result },
      this.buildHeaders(options, `task-complete:${safeId}:${safeToken}`),
      options.signal
    );
  }

  async sendSignal(
    correlationId: string,
    signalName: string,
    payload: Record<string, unknown> = {},
    options: RequestOptions = {}
  ): Promise<Record<string, unknown>> {
    const safeCorr = encodeURIComponent(requireNonBlank(correlationId, "correlationId"));
    const safeSig = encodeURIComponent(requireNonBlank(signalName, "signalName"));
    return this.requestJson<Record<string, unknown>>(
      "POST",
      `/v1/workflows/signals/${safeCorr}/${safeSig}`,
      payload,
      this.buildHeaders(options),
      options.signal
    );
  }

  async listHumanTasks(options: RequestOptions = {}): Promise<Record<string, unknown>[]> {
    return this.requestJson<Record<string, unknown>[]>(
      "GET",
      "/v1/human-tasks",
      undefined,
      this.buildHeaders(options),
      options.signal
    );
  }

  async completeHumanTask(
    taskId: string,
    approved: boolean,
    formData: Record<string, unknown> = {},
    options: RequestOptions = {}
  ): Promise<ExecutionSnapshot> {
    const safeId = encodeURIComponent(requireNonBlank(taskId, "taskId"));
    return this.requestJson<ExecutionSnapshot>(
      "POST",
      `/v1/human-tasks/${safeId}/complete`,
      { approved, form_data: formData },
      this.buildHeaders(options),
      options.signal
    );
  }

  async heartbeatTask(
    taskId: string,
    taskToken: string,
    leaseMs = 30_000,
    options: RequestOptions = {}
  ): Promise<{ renewed: boolean }> {
    const safeId = requireNonBlank(taskId, "taskId");
    const safeToken = requireNonBlank(taskToken, "taskToken");
    const effectiveLease = leaseMs > 0 ? leaseMs : 30_000;
    return this.requestJson<{ renewed: boolean }>(
      "POST",
      `/v1/tasks/${encodeURIComponent(safeId)}/heartbeat`,
      { task_token: safeToken, lease_ms: effectiveLease },
      this.buildHeaders(options),
      options.signal,
      true
    );
  }

  async failTask(
    taskId: string,
    taskToken: string,
    errorMessage: string,
    options: RequestOptions = {}
  ): Promise<ExecutionSnapshot> {
    const safeId = requireNonBlank(taskId, "taskId");
    const safeToken = requireNonBlank(taskToken, "taskToken");
    return this.requestJson<ExecutionSnapshot>(
      "POST",
      `/v1/tasks/${encodeURIComponent(safeId)}/fail`,
      { task_token: safeToken, error_message: errorMessage },
      this.buildHeaders(options, `task-fail:${safeId}:${safeToken}`),
      options.signal
    );
  }

  async updateWorkflow(
    workflowName: string,
    executionId: string,
    event: string,
    data: Record<string, unknown> = {},
    options: ResumeExecutionOptions = {}
  ): Promise<ExecutionSnapshot> {
    const safeWf = encodeURIComponent(requireNonBlank(workflowName, "workflowName"));
    const safeExec = encodeURIComponent(requireNonBlank(executionId, "executionId"));
    const safeEvent = requireNonBlank(event, "event");
    const idem = nonBlankOrDefault(options.idempotencyKey, crypto.randomUUID());
    return this.requestJson<ExecutionSnapshot>(
      "POST",
      `/v1/workflows/${safeWf}/executions/${safeExec}/update`,
      { event: safeEvent, data },
      this.buildHeaders(options, idem),
      options.signal
    );
  }

  async queryWorkflow(
    workflowName: string,
    executionId: string,
    expression: string,
    options: RequestOptions = {}
  ): Promise<QueryWorkflowResponse> {
    const safeWf = encodeURIComponent(requireNonBlank(workflowName, "workflowName"));
    const safeExec = encodeURIComponent(requireNonBlank(executionId, "executionId"));
    const safeExpr = requireNonBlank(expression, "expression");
    return this.requestJson<QueryWorkflowResponse>(
      "POST",
      `/v1/workflows/${safeWf}/executions/${safeExec}/query`,
      { expression: safeExpr },
      this.buildHeaders(options),
      options.signal
    );
  }

  private buildHeaders(options: RequestOptions = {}, idempotencyKey?: string): Record<string, string> {
    const headers: Record<string, string> = {
      "X-Tenant-Id": nonBlankOrDefault(options.tenantId, this.tenantId),
    };
    if (idempotencyKey?.trim()) headers["Idempotency-Key"] = idempotencyKey;
    if (options.traceId?.trim()) headers["X-Trace-Id"] = options.traceId;
    if (options.traceparent?.trim()) headers["traceparent"] = options.traceparent;
    return headers;
  }

  private async requestJson<T>(
    method: string,
    path: string,
    body?: unknown,
    extraHeaders: Record<string, string> = {},
    callerSignal?: AbortSignal,
    noRetry = false
  ): Promise<T> {
    const headers: Record<string, string> = { ...extraHeaders };
    if (body !== undefined) headers["Content-Type"] = "application/json";
    if (this.bearerToken) headers["Authorization"] = `Bearer ${this.bearerToken}`;
    const serializedBody = body !== undefined ? JSON.stringify(body) : undefined;
    const maxAttempts = noRetry ? 1 : this.retryPolicy.maxAttempts;

    for (let attempt = 1; ; attempt++) {
      const attemptController = new AbortController();
      const timeoutHandle = setTimeout(() => attemptController.abort(new Error("Request timeout")), this.timeoutMs);
      const onCallerAbort = () => attemptController.abort(callerSignal?.reason);
      if (callerSignal) {
        if (callerSignal.aborted) {
          clearTimeout(timeoutHandle);
          throw callerSignal.reason ?? new Error("Aborted");
        }
        callerSignal.addEventListener("abort", onCallerAbort, { once: true });
      }

      try {
        const resp = await this.fetchFn(`${this.baseUrl}${path}`, {
          method,
          headers,
          body: serializedBody,
          signal: attemptController.signal,
        });

        const contentLength = Number(resp.headers.get("content-length") ?? "0");
        if (contentLength > this.maxResponseBytes) {
          void resp.body?.cancel();
          throw new NetivotApiError(resp.status, "RESPONSE_TOO_LARGE", `Response exceeds ${this.maxResponseBytes} bytes`);
        }

        const text = await readBodyBounded(resp, this.maxResponseBytes);

        if (!resp.ok) {
          let code = `HTTP_${resp.status}`;
          let msg = text || resp.statusText;
          try {
            const parsed = JSON.parse(text) as { error?: string; message?: string };
            if (parsed.error) code = parsed.error;
            if (parsed.message) msg = parsed.message;
          } catch {
            // non-JSON error body
          }
          const err = new NetivotApiError(resp.status, code, msg);
          if (attempt >= maxAttempts || !err.isRetryable()) {
            throw err;
          }
        } else {
          if (!text) {
            return undefined as T;
          }
          return JSON.parse(text) as T;
        }
      } catch (err) {
        if (err instanceof SyntaxError) {
          throw err;
        }
        if (err instanceof NetivotApiError) {
          if (attempt >= maxAttempts || !err.isRetryable()) throw err;
        } else if (callerSignal?.aborted || attempt >= maxAttempts) {
          throw err;
        }
      } finally {
        clearTimeout(timeoutHandle);
        callerSignal?.removeEventListener("abort", onCallerAbort);
      }

      const exp = Math.min(
        this.retryPolicy.maxDelayMs,
        this.retryPolicy.baseDelayMs * Math.pow(2, Math.min(attempt - 1, 10))
      );
      const sleepMs = exp > 0 ? Math.floor(Math.random() * (exp + 1)) : 0;
      if (sleepMs > 0) await sleep(sleepMs, callerSignal);
    }
  }
}

function requireNonBlank(value: string, field: string): string {
  if (!value || !value.trim()) {
    throw new Error(`${field} must not be blank`);
  }
  return value;
}

function nonBlankOrDefault(value: string | undefined, fallback: string): string {
  return value && value.trim() ? value : fallback;
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason);
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal?.reason);
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

async function readBodyBounded(resp: Response, maxBytes: number): Promise<string> {
  if (!resp.body) {
    const text = await resp.text();
    if (Buffer.byteLength(text, "utf8") > maxBytes) {
      throw new NetivotApiError(resp.status, "RESPONSE_TOO_LARGE", `Response exceeds ${maxBytes} bytes`);
    }
    return text;
  }
  const reader = resp.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (value) {
        total += value.byteLength;
        if (total > maxBytes) {
          void reader.cancel();
          throw new NetivotApiError(resp.status, "RESPONSE_TOO_LARGE", `Response exceeds ${maxBytes} bytes`);
        }
        chunks.push(value);
      }
    }
  } finally {
    reader.releaseLock();
  }
  const merged = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    merged.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return new TextDecoder("utf-8").decode(merged);
}
