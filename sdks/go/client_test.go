package netivot

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestClientStartResumeRetryAndTypedErrors(t *testing.T) {
	var startAttempts atomic.Int32
	var seenKeys []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer jwt-123" {
			t.Fatalf("expected Bearer token, got %q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/workflows/pix-cashout/executions":
			seenKeys = append(seenKeys, r.Header.Get("Idempotency-Key"))
			if startAttempts.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":"UNAVAILABLE","message":"busy"}`))
				return
			}
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(ExecutionSnapshot{
				ExecutionID:   "01a285e8-9c4b-7000-b064-1b086ae55afd",
				WorkflowName:  "pix-cashout",
				CurrentState:  "DISPATCH_SPI",
				Status:        StatusWaitingAsync,
				TenantID:      "bank-a",
				CorrelationID: "corr-1",
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/workflows/resume/corr-1":
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(ExecutionSnapshot{
				ExecutionID:  "01a285e8-9c4b-7000-b064-1b086ae55afd",
				CurrentState: "COMPLETED_END",
				Status:       StatusCompleted,
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/admin/tenants":
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":"TENANT_SUSPENDED","message":"Tenant is suspended"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewClient(
		srv.URL,
		WithTenant("bank-a"),
		WithBearerToken("jwt-123"),
		WithRetryPolicy(RetryPolicy{MaxAttempts: 3, BaseDelayMs: 1, MaxDelayMs: 5}),
	)
	ctx := context.Background()

	snap, err := client.StartExecution(ctx, "pix-cashout", map[string]any{"amount": 100.0}, &StartOptions{CorrelationID: "corr-1"})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if snap.Status != StatusWaitingAsync {
		t.Fatalf("expected WAITING_ASYNC, got %s", snap.Status)
	}
	if len(seenKeys) != 2 || seenKeys[0] != seenKeys[1] {
		t.Fatalf("expected identical Idempotency-Key across retries, got %v", seenKeys)
	}

	resumed, err := client.ResumeExecution(ctx, "corr-1", "SPI_CONFIRMED", nil, nil)
	if err != nil {
		t.Fatalf("unexpected resume err: %v", err)
	}
	if !resumed.Status.IsTerminal() {
		t.Fatalf("expected terminal status, got %s", resumed.Status)
	}

	_, err = client.CreateTenant(ctx, "x", "X", nil)
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != 403 || apiErr.Code != "TENANT_SUSPENDED" || apiErr.IsRetryable() {
		t.Fatalf("expected non-retryable APIError 403 TENANT_SUSPENDED, got %v", err)
	}
}

func TestUpdateQueryAndWorkerLifecycle(t *testing.T) {
	var heartbeats int
	var completed bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/workflows/pix-cashout/executions/exec-1/update":
			_, _ = w.Write([]byte(`{"executionId":"exec-1","workflowName":"pix-cashout","workflowVersion":"1.0.0","idempotencyKey":"k1","correlationId":"c1","currentState":"SETTLE","status":"COMPLETED","contextData":{},"tenantId":"default","version":2,"createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-01T00:00:00Z"}`))
		case "/v1/workflows/pix-cashout/executions/exec-1/query":
			_, _ = w.Write([]byte(`{"executionId":"exec-1","currentState":"SETTLE","status":"COMPLETED","result":500}`))
		case "/v1/tasks/poll":
			if !completed {
				_, _ = w.Write([]byte(`{"found":true,"task_id":"t-1","task_token":"tok-1","execution_id":"exec-1","state_name":"STEP_1","payload":{"x":1}}`))
			} else {
				_, _ = w.Write([]byte(`{"found":false}`))
			}
		case "/v1/tasks/t-1/heartbeat":
			heartbeats++
			_, _ = w.Write([]byte(`{"renewed":true}`))
		case "/v1/tasks/t-1/complete":
			completed = true
			_, _ = w.Write([]byte(`{"executionId":"exec-1","workflowName":"pix-cashout","workflowVersion":"1.0.0","idempotencyKey":"k1","correlationId":"c1","currentState":"DONE","status":"COMPLETED","contextData":{},"tenantId":"default","version":3,"createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-01T00:00:00Z"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewClient(srv.URL)
	upd, err := client.UpdateWorkflow(context.Background(), "pix-cashout", "exec-1", "CONFIRM", map[string]any{"ok": true}, nil)
	if err != nil || upd.Status != "COMPLETED" {
		t.Fatalf("update failed: %v %+v", err, upd)
	}

	q, err := client.QueryWorkflow(context.Background(), "pix-cashout", "exec-1", "payload.amount", nil)
	if err != nil || q["result"] != float64(500) {
		t.Fatalf("query failed: %v %+v", err, q)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 220*time.Millisecond)
	defer cancel()
	_ = client.StartWorker(ctx, WorkerConfig{
		QueueName:         "q1",
		WorkerID:          "w1",
		LeaseMs:           120,
		HeartbeatInterval: 40 * time.Millisecond,
		PollInterval:      30 * time.Millisecond,
	}, func(ctx context.Context, task PolledTask) (map[string]any, error) {
		time.Sleep(90 * time.Millisecond)
		return map[string]any{"done": true}, nil
	})

	if !completed || heartbeats == 0 {
		t.Fatalf("expected task completion and >=1 heartbeat, got completed=%v heartbeats=%d", completed, heartbeats)
	}
}
