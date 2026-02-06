package qasirworker

import "context"

// Dispatcher manages a pool of workers and routes jobs to them.
type Dispatcher struct {
	maxWorkers int
	workerPool chan chan Job
	jobQueue   chan Job
	workers    []Worker
	ctx        context.Context
	cancel     context.CancelFunc
}

// NewDispatcher creates a Dispatcher with the given worker count and queue size.
func NewDispatcher(maxWorkers int, maxQueue int) *Dispatcher {
	ctx, cancel := context.WithCancel(context.Background())
	return &Dispatcher{
		maxWorkers: maxWorkers,
		workerPool: make(chan chan Job, maxWorkers),
		jobQueue:   make(chan Job, maxQueue),
		ctx:        ctx,
		cancel:     cancel,
	}
}

// Submit adds a job to the dispatcher's queue.
// Returns false if the dispatcher has been stopped.
func (d *Dispatcher) Submit(job Job) bool {
	select {
	case <-d.ctx.Done():
		return false
	default:
	}
	select {
	case d.jobQueue <- job:
		return true
	case <-d.ctx.Done():
		return false
	}
}

// Run starts all workers and the dispatch loop.
func (d *Dispatcher) Run() {
	d.workers = make([]Worker, d.maxWorkers)
	for i := 0; i < d.maxWorkers; i++ {
		worker := NewWorker(d.workerPool, d.ctx)
		d.workers[i] = worker
		worker.Start()
	}

	go d.dispatch()
}

// dispatch routes queued jobs to available workers.
// It blocks on the worker pool directly instead of spawning a goroutine per job,
// which prevents unbounded goroutine growth under load.
func (d *Dispatcher) dispatch() {
	for {
		select {
		case job := <-d.jobQueue:
			// Wait for an available worker — this is bounded by maxWorkers.
			select {
			case jobChannel := <-d.workerPool:
				jobChannel <- job
			case <-d.ctx.Done():
				return
			}
		case <-d.ctx.Done():
			return
		}
	}
}

// Stop gracefully shuts down the dispatcher and all its workers.
func (d *Dispatcher) Stop() {
	d.cancel()
}
