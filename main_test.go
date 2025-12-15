package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/harshakonda/heapcheck/guard"
)

func TestWorkerPoolBasic(t *testing.T) {
	defer guard.VerifyNone(t,
		guard.MaxGoroutines(5),
		guard.SettleTime(200*time.Millisecond),
	)

	pool := NewWorkerPool(2, 10)
	pool.Start()

	// Submit a task
	pool.Submit(Task{
		ID:   "test-1",
		Type: "email",
		Payload: map[string]interface{}{
			"to": "test@example.com",
		},
	})

	// Wait for result
	select {
	case result := <-pool.Results():
		if result.TaskID != "test-1" {
			t.Errorf("expected task-id 'test-1', got '%s'", result.TaskID)
		}
		if result.Status != "completed" {
			t.Errorf("expected status 'completed', got '%s'", result.Status)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for result")
	}

	pool.Stop()
}

func TestWorkerPoolMultipleTasks(t *testing.T) {
	defer guard.VerifyNone(t,
		guard.MaxGoroutines(5),
		guard.SettleTime(300*time.Millisecond),
	)

	pool := NewWorkerPool(4, 20)
	pool.Start()

	// Submit multiple tasks
	taskCount := 10
	for i := 0; i < taskCount; i++ {
		pool.Submit(Task{
			ID:      "task-" + string(rune('A'+i)),
			Type:    "notify",
			Payload: map[string]interface{}{"channel": "slack"},
		})
	}

	// Collect results
	results := make([]Result, 0, taskCount)
	timeout := time.After(2 * time.Second)

	for len(results) < taskCount {
		select {
		case r := <-pool.Results():
			results = append(results, r)
		case <-timeout:
			t.Fatalf("timeout: got %d results, expected %d", len(results), taskCount)
		}
	}

	pool.Stop()

	if len(results) != taskCount {
		t.Errorf("expected %d results, got %d", taskCount, len(results))
	}
}

func TestWorkerPoolUnknownTaskType(t *testing.T) {
	defer guard.VerifyNone(t,
		guard.MaxGoroutines(5),
		guard.SettleTime(200*time.Millisecond),
	)

	pool := NewWorkerPool(1, 10)
	pool.Start()

	pool.Submit(Task{
		ID:   "bad-task",
		Type: "unknown",
	})

	result := <-pool.Results()
	if result.Status != "failed" {
		t.Errorf("expected status 'failed', got '%s'", result.Status)
	}
	if result.Error == "" {
		t.Error("expected error message")
	}

	pool.Stop()
}

func TestWorkerPoolStats(t *testing.T) {
	defer guard.VerifyNone(t,
		guard.MaxGoroutines(5),
		guard.SettleTime(200*time.Millisecond),
	)

	pool := NewWorkerPool(2, 10)
	pool.Start()

	// Submit tasks
	pool.Submit(Task{ID: "1", Type: "email", Payload: map[string]interface{}{}})
	pool.Submit(Task{ID: "2", Type: "unknown", Payload: map[string]interface{}{}})

	// Wait for processing
	<-pool.Results()
	<-pool.Results()

	stats := pool.Stats()
	if stats["processed"].(int64) != 1 {
		t.Errorf("expected 1 processed, got %v", stats["processed"])
	}
	if stats["failed"].(int64) != 1 {
		t.Errorf("expected 1 failed, got %v", stats["failed"])
	}

	pool.Stop()
}

func TestServerHandleSubmit(t *testing.T) {
	defer guard.VerifyNone(t,
		guard.MaxGoroutines(5),
		guard.SettleTime(200*time.Millisecond),
	)

	pool := NewWorkerPool(2, 10)
	pool.Start()
	server := NewServer(pool)

	body := bytes.NewBufferString(`{"type":"email","payload":{"to":"test@test.com"}}`)
	req := httptest.NewRequest(http.MethodPost, "/tasks", body)
	w := httptest.NewRecorder()

	server.HandleSubmit(w, req)

	if w.Code != http.StatusAccepted {
		t.Errorf("expected 202, got %d", w.Code)
	}

	var resp map[string]string
	json.NewDecoder(w.Body).Decode(&resp)

	if resp["status"] != "queued" {
		t.Errorf("expected 'queued', got '%s'", resp["status"])
	}

	pool.Stop()
}

func TestServerHandleStats(t *testing.T) {
	defer guard.VerifyNone(t,
		guard.MaxGoroutines(5),
		guard.SettleTime(200*time.Millisecond),
	)

	pool := NewWorkerPool(2, 10)
	pool.Start()
	server := NewServer(pool)

	req := httptest.NewRequest(http.MethodGet, "/stats", nil)
	w := httptest.NewRecorder()

	server.HandleStats(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}

	var stats map[string]interface{}
	json.NewDecoder(w.Body).Decode(&stats)

	if stats["num_workers"].(float64) != 2 {
		t.Errorf("expected 2 workers, got %v", stats["num_workers"])
	}

	pool.Stop()
}

func TestServerRoutes(t *testing.T) {
	defer guard.VerifyNone(t,
		guard.MaxGoroutines(5),
		guard.SettleTime(200*time.Millisecond),
	)

	pool := NewWorkerPool(1, 10)
	pool.Start()
	server := NewServer(pool)
	handler := server.Routes()

	// Health check
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}

	pool.Stop()
}

func TestWorkerPoolGracefulShutdown(t *testing.T) {
	g := guard.Check(t,
		guard.MaxGoroutines(5),
		guard.SettleTime(200*time.Millisecond),
	)

	pool := NewWorkerPool(4, 10)
	pool.Start()
	g.Checkpoint("after start")

	// Submit some tasks
	for i := 0; i < 5; i++ {
		pool.Submit(Task{
			ID:   "task",
			Type: "notify",
			Payload: map[string]interface{}{},
		})
	}
	g.Checkpoint("after submit")

	// Drain results
	go func() {
		for range pool.Results() {
		}
	}()

	time.Sleep(100 * time.Millisecond)
	pool.Stop()
	g.Checkpoint("after stop")

	g.Verify()
}
