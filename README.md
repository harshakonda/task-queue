# task-queue

A robust background job processor with configurable worker pools for Go applications.

## Features

- Configurable worker pool concurrency
- Multiple job types (email, report, notification)
- Graceful shutdown handling
- Built-in memory leak detection in tests

## Endpoints

| Method | Path | Description |
|--------|------|-------------|
| POST | /tasks | Submit a new task |
| GET | /results | Get recent results |
| GET | /stats | Get worker pool stats |
| GET | /health | Health check |

## Run

```bash
go run main.go
```

## Test with Leak Detection

```bash
go test -v ./...
```

## Example Usage

```bash
# Submit email task
curl -X POST http://localhost:8081/tasks \
  -H "Content-Type: application/json" \
  -d '{"type":"email","payload":{"to":"user@example.com"}}'

# Submit report task
curl -X POST http://localhost:8081/tasks \
  -H "Content-Type: application/json" \
  -d '{"type":"report","payload":{"format":"pdf"}}'

# Check stats
curl http://localhost:8081/stats

# Get results
curl http://localhost:8081/results
```

## Heapcheck Integration

Tests use `guard.VerifyNone(t)` with goroutine allowance for worker pools:

```go
func TestWorkerPoolBasic(t *testing.T) {
    defer guard.VerifyNone(t,
        guard.MaxGoroutines(5),
        guard.SettleTime(200*time.Millisecond),
    )
    
    pool := NewWorkerPool(2, 10)
    pool.Start()
    // ... test code ...
    pool.Stop()
}
```

Manual checkpoints track goroutine lifecycle:

```go
func TestWorkerPoolGracefulShutdown(t *testing.T) {
    g := guard.Check(t)
    
    pool := NewWorkerPool(4, 10)
    pool.Start()
    g.Checkpoint("after start")  // logs goroutine count
    
    pool.Stop()
    g.Checkpoint("after stop")   // should be back to baseline
    
    g.Verify()
}
```
