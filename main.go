// Package main demonstrates a task queue with worker pool and heapcheck integration.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Task represents a unit of work
type Task struct {
	ID        string                 `json:"id"`
	Type      string                 `json:"type"`
	Payload   map[string]interface{} `json:"payload"`
	CreatedAt time.Time              `json:"created_at"`
}

// Result represents the result of a task
type Result struct {
	TaskID    string        `json:"task_id"`
	Status    string        `json:"status"`
	Output    interface{}   `json:"output,omitempty"`
	Error     string        `json:"error,omitempty"`
	Duration  time.Duration `json:"duration"`
	CreatedAt time.Time     `json:"created_at"`
}

// WorkerPool manages a pool of workers
type WorkerPool struct {
	tasks      chan Task
	results    chan Result
	numWorkers int
	wg         sync.WaitGroup
	ctx        context.Context
	cancel     context.CancelFunc

	// Metrics
	processed atomic.Int64
	failed    atomic.Int64
}

// NewWorkerPool creates a new worker pool
func NewWorkerPool(numWorkers, bufferSize int) *WorkerPool {
	ctx, cancel := context.WithCancel(context.Background())
	return &WorkerPool{
		tasks:      make(chan Task, bufferSize),
		results:    make(chan Result, bufferSize),
		numWorkers: numWorkers,
		ctx:        ctx,
		cancel:     cancel,
	}
}

// Start starts the worker pool
func (p *WorkerPool) Start() {
	for i := 0; i < p.numWorkers; i++ {
		p.wg.Add(1)
		go p.worker(i)
	}
	log.Printf("Started %d workers", p.numWorkers)
}

// worker processes tasks from the queue
func (p *WorkerPool) worker(id int) {
	defer p.wg.Done()

	for {
		select {
		case <-p.ctx.Done():
			log.Printf("Worker %d shutting down", id)
			return
		case task, ok := <-p.tasks:
			if !ok {
				return
			}
			result := p.processTask(task)
			p.results <- result
		}
	}
}

// processTask processes a single task
func (p *WorkerPool) processTask(task Task) Result {
	start := time.Now()

	result := Result{
		TaskID:    task.ID,
		CreatedAt: time.Now(),
	}

	// Simulate processing based on task type
	switch task.Type {
	case "email":
		result.Output = p.sendEmail(task.Payload)
		result.Status = "completed"
		p.processed.Add(1)

	case "report":
		result.Output = p.generateReport(task.Payload)
		result.Status = "completed"
		p.processed.Add(1)

	case "notify":
		result.Output = p.sendNotification(task.Payload)
		result.Status = "completed"
		p.processed.Add(1)

	default:
		result.Status = "failed"
		result.Error = fmt.Sprintf("unknown task type: %s", task.Type)
		p.failed.Add(1)
	}

	result.Duration = time.Since(start)
	return result
}

// sendEmail simulates sending an email
func (p *WorkerPool) sendEmail(payload map[string]interface{}) map[string]interface{} {
	time.Sleep(10 * time.Millisecond) // Simulate work
	return map[string]interface{}{
		"sent": true,
		"to":   payload["to"],
	}
}

// generateReport simulates generating a report
func (p *WorkerPool) generateReport(payload map[string]interface{}) map[string]interface{} {
	time.Sleep(20 * time.Millisecond) // Simulate work
	return map[string]interface{}{
		"report_id": "RPT-001",
		"rows":      100,
	}
}

// sendNotification simulates sending a notification
func (p *WorkerPool) sendNotification(payload map[string]interface{}) map[string]interface{} {
	time.Sleep(5 * time.Millisecond) // Simulate work
	return map[string]interface{}{
		"delivered": true,
		"channel":   payload["channel"],
	}
}

// Submit adds a task to the queue
func (p *WorkerPool) Submit(task Task) {
	task.CreatedAt = time.Now()
	p.tasks <- task
}

// Results returns the results channel
func (p *WorkerPool) Results() <-chan Result {
	return p.results
}

// Stop gracefully stops the worker pool
func (p *WorkerPool) Stop() {
	p.cancel()
	close(p.tasks)
	p.wg.Wait()
	close(p.results)
	log.Printf("Worker pool stopped. Processed: %d, Failed: %d",
		p.processed.Load(), p.failed.Load())
}

// Stats returns current statistics
func (p *WorkerPool) Stats() map[string]interface{} {
	return map[string]interface{}{
		"processed":   p.processed.Load(),
		"failed":      p.failed.Load(),
		"queue_size":  len(p.tasks),
		"num_workers": p.numWorkers,
	}
}

// Server wraps the worker pool with HTTP handlers
type Server struct {
	pool    *WorkerPool
	results []Result
	mu      sync.RWMutex
}

// NewServer creates a new server
func NewServer(pool *WorkerPool) *Server {
	s := &Server{
		pool:    pool,
		results: make([]Result, 0),
	}

	// Collect results in background
	go s.collectResults()

	return s
}

// collectResults collects results from workers
func (s *Server) collectResults() {
	for result := range s.pool.Results() {
		s.mu.Lock()
		s.results = append(s.results, result)
		// Keep only last 100 results
		if len(s.results) > 100 {
			s.results = s.results[1:]
		}
		s.mu.Unlock()
	}
}

// HandleSubmit handles POST /tasks
func (s *Server) HandleSubmit(w http.ResponseWriter, r *http.Request) {
	var task Task
	if err := json.NewDecoder(r.Body).Decode(&task); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}

	if task.ID == "" {
		task.ID = fmt.Sprintf("task-%d", time.Now().UnixNano())
	}

	s.pool.Submit(task)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]string{
		"task_id": task.ID,
		"status":  "queued",
	})
}

// HandleResults handles GET /results
func (s *Server) HandleResults(w http.ResponseWriter, r *http.Request) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.results)
}

// HandleStats handles GET /stats
func (s *Server) HandleStats(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.pool.Stats())
}

// Routes returns HTTP routes
func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", s.HandleSubmit)
	mux.HandleFunc("GET /results", s.HandleResults)
	mux.HandleFunc("GET /stats", s.HandleStats)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("OK"))
	})
	return mux
}

func main() {
	pool := NewWorkerPool(4, 100)
	pool.Start()

	server := NewServer(pool)

	log.Println("Starting server on :8081")
	if err := http.ListenAndServe(":8081", server.Routes()); err != nil {
		log.Fatal(err)
	}
}
