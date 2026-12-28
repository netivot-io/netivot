package netivot

import (
	"context"
	"sync"
	"time"
)

type WorkerConfig struct {
	QueueName         string
	WorkerID          string
	TenantID          string
	LeaseMs           int64
	HeartbeatInterval time.Duration
	PollInterval      time.Duration
	Concurrency       int
}

type PolledTask struct {
	TaskID      string
	TaskToken   string
	ExecutionID string
	StateName   string
	Payload     map[string]any
}

type TaskHandler func(ctx context.Context, task PolledTask) (map[string]any, error)

// StartWorker runs a pull-based worker loop with automatic lease heartbeats and graceful shutdown on ctx.Done().
func (c *Client) StartWorker(ctx context.Context, cfg WorkerConfig, handler TaskHandler) error {
	if cfg.LeaseMs <= 0 {
		cfg.LeaseMs = 30_000
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = time.Duration(cfg.LeaseMs/3) * time.Millisecond
		if cfg.HeartbeatInterval < 50*time.Millisecond {
			cfg.HeartbeatInterval = 50 * time.Millisecond
		}
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 250 * time.Millisecond
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}

	reqOpts := &RequestOptions{TenantID: cfg.TenantID}
	sem := make(chan struct{}, cfg.Concurrency)
	var wg sync.WaitGroup

	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			return ctx.Err()
		default:
		}

		res, err := c.PollTask(ctx, cfg.QueueName, cfg.WorkerID, cfg.LeaseMs, reqOpts)
		if err != nil {
			if ctx.Err() != nil {
				wg.Wait()
				return ctx.Err()
			}
			select {
			case <-ctx.Done():
				wg.Wait()
				return ctx.Err()
			case <-time.After(cfg.PollInterval):
			}
			continue
		}

		found, _ := res["found"].(bool)
		if !found {
			select {
			case <-ctx.Done():
				wg.Wait()
				return ctx.Err()
			case <-time.After(cfg.PollInterval):
			}
			continue
		}

		task := PolledTask{
			TaskID:      strVal(res["task_id"]),
			TaskToken:   strVal(res["task_token"]),
			ExecutionID: strVal(res["execution_id"]),
			StateName:   strVal(res["state_name"]),
		}
		if p, ok := res["payload"].(map[string]any); ok {
			task.Payload = p
		} else {
			task.Payload = map[string]any{}
		}

		sem <- struct{}{}
		wg.Add(1)
		go func(t PolledTask) {
			defer wg.Done()
			defer func() { <-sem }()

			hbCtx, cancelHb := context.WithCancel(ctx)
			defer cancelHb()
			go func() {
				ticker := time.NewTicker(cfg.HeartbeatInterval)
				defer ticker.Stop()
				for {
					select {
					case <-hbCtx.Done():
						return
					case <-ticker.C:
						_, _ = c.HeartbeatTask(hbCtx, t.TaskID, t.TaskToken, cfg.LeaseMs, reqOpts)
					}
				}
			}()

			out, hErr := handler(ctx, t)
			cancelHb()
			if hErr != nil {
				_, _ = c.FailTask(context.Background(), t.TaskID, t.TaskToken, hErr.Error(), reqOpts)
				return
			}
			_, _ = c.CompleteTask(context.Background(), t.TaskID, t.TaskToken, out, reqOpts)
		}(task)
	}
}

func strVal(v any) string {
	s, _ := v.(string)
	return s
}
