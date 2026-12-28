# Netivot TypeScript SDK (`@netivot/sdk`)

Official TypeScript / Node.js (18+) client SDK for the [Netivot Saga Execution Coordinator](https://github.com/netivot-io/netivot).

## Features

- Zero runtime dependencies (uses native `fetch` and `crypto.randomUUID()`)
- Full TypeScript types (`ExecutionSnapshot`, `ExecutionDetails`, `Tenant`, `WorkflowSummary`, `NetivotApiError`)
- Automatic `Idempotency-Key` & `X-Correlation-Id` generation (preserved across retries)
- Configurable `retryPolicy` (`maxAttempts`, `baseDelayMs`, `maxDelayMs`) and `AbortSignal` support
- Multi-tenant (`X-Tenant-Id`), Bearer JWT, and W3C `traceparent` propagation

## Installation

```bash
npm install github:netivot-io/sdk-typescript
```

## Quick Start

```ts
import { NetivotClient, NetivotApiError } from "@netivot/sdk";

const client = new NetivotClient({
  baseUrl: "http://localhost:8080",
  tenantId: "default",
  bearerToken: process.env.NETIVOT_JWT,
  retryPolicy: { maxAttempts: 3, baseDelayMs: 100, maxDelayMs: 2000 },
});

async function main() {
  // 1. Start a saga execution
  const started = await client.startExecution(
    "pix-cashout",
    { amount: 250.0, pix_key: "user@example.com" },
    { correlationId: "corr-demo-001" }
  );
  console.log("Started:", started.execution_id, started.status);

  // 2. Resume async callback
  const completed = await client.resumeExecution(
    started.correlation_id,
    "SPI_CONFIRMED",
    { end_to_end_id: "E2E-001" }
  );
  console.log("Completed:", completed.status, completed.current_state);
}

main().catch((err) => {
  if (err instanceof NetivotApiError) {
    console.error(`API error ${err.statusCode} (${err.errorCode}): ${err.message}`);
  }
  process.exit(1);
});
```

## Running Tests & Build

```bash
npm install
npm run build
npm test
```
