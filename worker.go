package qasirworker

import (
	"context"
	"fmt"
	"log"
)

// Worker represents the worker that executes the job.
type Worker struct {
	workerPool chan chan Job
	jobChannel chan Job
	ctx        context.Context
	cancel     context.CancelFunc
}

// NewWorker creates a new Worker registered to the given pool.
func NewWorker(workerPool chan chan Job, ctx context.Context) Worker {
	wCtx, cancel := context.WithCancel(ctx)
	return Worker{
		workerPool: workerPool,
		jobChannel: make(chan Job),
		ctx:        wCtx,
		cancel:     cancel,
	}
}

// Start launches the worker loop. The worker registers itself as available,
// picks up jobs, and handles them until the context is cancelled.
func (w *Worker) Start() {
	go func() {
		for {
			// Register the current worker into the worker queue.
			select {
			case w.workerPool <- w.jobChannel:
			case <-w.ctx.Done():
				return
			}

			select {
			case job := <-w.jobChannel:
				w.execute(job)
			case <-w.ctx.Done():
				return
			}
		}
	}()
}

// execute runs the job with panic recovery so a single bad job
// cannot kill the worker goroutine.
func (w *Worker) execute(job Job) {
	defer func() {
		if r := recover(); r != nil {
			err := fmt.Errorf("panic in job handler: %v", r)
			log.Println(err)
			if job.OnError != nil {
				job.OnError(err)
			}
		}
	}()

	if err := job.Executor.Handle(); err != nil {
		log.Printf("job error: %v", err)
		if job.OnError != nil {
			job.OnError(err)
		}
	}
}

// Stop signals the worker to stop listening for work requests.
func (w *Worker) Stop() {
	w.cancel()
}
