## Qasir Worker

A lightweight Go worker pool for processing asynchronous jobs via goroutines and channels.

### Features

- **Worker pool pattern** — fixed number of goroutines process jobs concurrently
- **Graceful shutdown** — context-based cancellation stops the dispatcher and all workers
- **Panic recovery** — a panicking job handler won't kill the worker
- **Error callbacks** — optional `OnError` callback per job
- **No global state** — multiple dispatchers can run independently
- **Zero dependencies** — pure Go standard library

### Installation

```
go get github.com/kukuhpro/qasirworker
```

### Usage

```go
package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/kukuhpro/qasirworker"
)

// Define a payload that implements ExecutorInterface.
type Payload struct {
	Message string
}

func (p *Payload) Handle() error {
	log.Println(p.Message)
	return nil
}

func main() {
	// Create and start a dispatcher with 4 workers and a queue of 100.
	d := qasirworker.NewDispatcher(4, 100)
	d.Run()

	// Submit jobs.
	for i := 0; i < 10; i++ {
		d.Submit(qasirworker.Job{
			Executor: &Payload{Message: "hello from job"},
			OnError:  func(err error) { log.Printf("job error: %v", err) },
		})
	}

	// Wait for interrupt, then shut down gracefully.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig

	d.Stop()
	log.Println("shutdown complete")
}
```

### API

| Function / Method | Description |
|---|---|
| `NewDispatcher(maxWorkers, maxQueue int) *Dispatcher` | Create a new dispatcher |
| `(*Dispatcher).Run()` | Start workers and the dispatch loop |
| `(*Dispatcher).Submit(job Job) bool` | Enqueue a job; returns false if stopped |
| `(*Dispatcher).Stop()` | Gracefully shut down all workers |

### Running Tests

```
go test -v -race ./...
```
