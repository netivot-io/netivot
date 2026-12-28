import { describe, it } from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { NetivotApiError, NetivotClient, TaskWorker } from "../src/index.js";

describe("NetivotClient (TypeScript SDK)", () => {
  it("retries 503 with same Idempotency-Key, propagates traceparent, and throws typed errors", async () => {
    const seenKeys: string[] = [];
    let attempts = 0;

    const server = http.createServer((req, res) => {
      assert.equal(req.headers["authorization"], "Bearer jwt-ts");
      res.setHeader("Content-Type", "application/json");

      if (req.method === "POST" && req.url === "/v1/workflows/pix-cashout/executions") {
        seenKeys.push(String(req.headers["idempotency-key"] ?? ""));
        assert.equal(req.headers["x-tenant-id"], "bank-a");
        assert.equal(req.headers["traceparent"], "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");
        attempts++;
        if (attempts === 1) {
          res.statusCode = 503;
          res.end(JSON.stringify({ error: "UNAVAILABLE", message: "busy" }));
          return;
        }
        res.statusCode = 202;
        res.end(
          JSON.stringify({
            execution_id: "01a285e8-9c4b-7000-b064-1b086ae55afd",
            workflow_name: "pix-cashout",
            workflow_version: "1.0.0",
            idempotency_key: req.headers["idempotency-key"],
            correlation_id: "corr-ts-1",
            current_state: "DISPATCH_SPI",
            status: "WAITING_ASYNC",
            context_data: {},
            tenant_id: "bank-a",
            version: 2,
            created_at: "2026-12-17T12:00:00Z",
            updated_at: "2026-12-17T12:00:00Z",
          })
        );
        return;
      }

      if (req.method === "POST" && req.url === "/v1/admin/tenants") {
        res.statusCode = 409;
        res.end(JSON.stringify({ error: "TENANT_ALREADY_EXISTS", message: "Already exists" }));
        return;
      }

      res.statusCode = 404;
      res.end(JSON.stringify({ error: "NOT_FOUND", message: "Not found" }));
    });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address() as { port: number };
    const client = new NetivotClient({
      baseUrl: `http://127.0.0.1:${addr.port}`,
      tenantId: "bank-a",
      bearerToken: "jwt-ts",
      retryPolicy: { maxAttempts: 3, baseDelayMs: 1, maxDelayMs: 5 },
    });

    try {
      const snap = await client.startExecution(
        "pix-cashout",
        { amount: 150 },
        {
          correlationId: "corr-ts-1",
          idempotencyKey: "   ",
          traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        }
      );
      assert.equal(snap.status, "WAITING_ASYNC");
      assert.equal(seenKeys.length, 2);
      assert.equal(seenKeys[0], seenKeys[1]);
      assert.ok(seenKeys[0].length > 10);

      await assert.rejects(
        () => client.createTenant("bank-a", "Bank A"),
        (err: unknown) =>
          err instanceof NetivotApiError &&
          err.statusCode === 409 &&
          err.errorCode === "TENANT_ALREADY_EXISTS" &&
          err.isConflict() &&
          !err.isRetryable()
      );
    } finally {
      server.close();
    }
  });

  it("supports updateWorkflow, queryWorkflow, and TaskWorker with heartbeat", async () => {
    let heartbeats = 0;
    let completed = false;
    const mockFetch: typeof fetch = async (input) => {
      const url = String(input);
      if (url.endsWith("/update")) {
        return new Response(JSON.stringify({ execution_id: "e1", workflow_name: "w", workflow_version: "1.0.0", idempotency_key: "k", correlation_id: "c", current_state: "DONE", status: "COMPLETED", context_data: {}, tenant_id: "default", version: 2, created_at: "", updated_at: "" }), { status: 200 });
      }
      if (url.endsWith("/query")) {
        return new Response(JSON.stringify({ executionId: "e1", currentState: "DONE", status: "COMPLETED", result: 42 }), { status: 200 });
      }
      if (url.endsWith("/v1/tasks/poll")) {
        return new Response(JSON.stringify(completed ? { found: false } : { found: true, task_id: "t1", task_token: "tok1", execution_id: "e1", state_name: "S1", payload: {} }), { status: 200 });
      }
      if (url.endsWith("/heartbeat")) {
        heartbeats++;
        return new Response(JSON.stringify({ renewed: true }), { status: 200 });
      }
      if (url.endsWith("/complete")) {
        completed = true;
        return new Response(JSON.stringify({ execution_id: "e1", workflow_name: "w", workflow_version: "1.0.0", idempotency_key: "k", correlation_id: "c", current_state: "DONE", status: "COMPLETED", context_data: {}, tenant_id: "default", version: 3, created_at: "", updated_at: "" }), { status: 200 });
      }
      return new Response("{}", { status: 404 });
    };

    const client = new NetivotClient({ baseUrl: "http://localhost:8080", fetchFn: mockFetch });
    const upd = await client.updateWorkflow("w", "e1", "CONFIRM", { ok: true });
    assert.equal(upd.status, "COMPLETED");
    assert.equal(upd.execution_id, "e1");

    const q = await client.queryWorkflow("w", "e1", "payload.answer");
    assert.equal(q.result, 42);

    const worker = new TaskWorker(client, { queueName: "q", workerId: "w1", leaseMs: 120, heartbeatIntervalMs: 35, pollIntervalMs: 25 }, async () => {
      await new Promise((r) => setTimeout(r, 90));
      return { ok: true };
    });
    worker.start();
    await new Promise((r) => setTimeout(r, 180));
    await worker.stop();
    assert.equal(completed, true);
    assert.ok(heartbeats >= 1);
  });

  it("isolates completeTask errors from failTask and aborts handler on lease loss", async () => {
    let failCalled = false;
    let fencedAborted = false;
    let pollCount = 0;

    const mockFetch: typeof fetch = async (input) => {
      const url = String(input);
      if (url.endsWith("/v1/tasks/poll")) {
        pollCount++;
        if (pollCount === 1) {
          return new Response(JSON.stringify({ found: true, task_id: "t-ok", task_token: "tok1", execution_id: "e1", state_name: "S1", payload: {} }), { status: 200 });
        }
        if (pollCount === 2) {
          return new Response(JSON.stringify({ found: true, task_id: "t-fence", task_token: "tok2", execution_id: "e2", state_name: "S2", payload: {} }), { status: 200 });
        }
        return new Response(JSON.stringify({ found: false }), { status: 200 });
      }
      if (url.includes("/t-ok/complete")) {
        return new Response(JSON.stringify({ error: "DOWN", message: "503" }), { status: 503 });
      }
      if (url.includes("/t-fence/heartbeat")) {
        return new Response(JSON.stringify({ renewed: false }), { status: 200 });
      }
      if (url.includes("/t-ok/fail")) {
        failCalled = true;
        return new Response("{}", { status: 200 });
      }
      if (url.includes("/t-fence/fail")) {
        return new Response(JSON.stringify({ execution_id: "e2", workflow_name: "w", workflow_version: "1.0.0", idempotency_key: "k", correlation_id: "c", current_state: "S2", status: "FAILED", context_data: {}, tenant_id: "default", version: 2, created_at: "", updated_at: "" }), { status: 200 });
      }
      return new Response("{}", { status: 200 });
    };

    const client = new NetivotClient({ baseUrl: "http://localhost:8080", retryPolicy: { maxAttempts: 1 }, fetchFn: mockFetch });
    const worker = new TaskWorker(
      client,
      { queueName: "q", workerId: "w1", concurrency: 2, leaseMs: 100, heartbeatIntervalMs: 25, pollIntervalMs: 20 },
      async (task, signal) => {
        if (task.taskId === "t-ok") return { done: true };
        await new Promise<void>((resolve) => {
          signal.addEventListener("abort", () => { fencedAborted = true; resolve(); }, { once: true });
        });
        throw new Error("aborted");
      }
    );
    worker.start();
    await new Promise((r) => setTimeout(r, 200));
    await worker.stop();

    assert.equal(failCalled, false);
    assert.equal(fencedAborted, true);
  });
});
