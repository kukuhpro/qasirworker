package qasirworker

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// --- test helpers ---

type counterExecutor struct {
	count *atomic.Int64
	wg    *sync.WaitGroup
}

func (c *counterExecutor) Handle() error {
	c.count.Add(1)
	c.wg.Done()
	return nil
}

type errorExecutor struct {
	errCh chan error
}

func (e *errorExecutor) Handle() error {
	return errors.New("job failed")
}

type panicExecutor struct{}

func (p *panicExecutor) Handle() error {
	panic("something went wrong")
}

type slowExecutor struct {
	done chan struct{}
}

func (s *slowExecutor) Handle() error {
	<-s.done
	return nil
}

// --- tests ---

func TestDispatcherProcessesAllJobs(t *testing.T) {
	d := NewDispatcher(4, 100)
	d.Run()
	defer d.Stop()

	var count atomic.Int64
	var wg sync.WaitGroup
	n := 50

	wg.Add(n)
	for i := 0; i < n; i++ {
		job := Job{Executor: &counterExecutor{count: &count, wg: &wg}}
		if !d.Submit(job) {
			t.Fatal("Submit returned false unexpectedly")
		}
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out: only %d of %d jobs completed", count.Load(), n)
	}

	if got := count.Load(); got != int64(n) {
		t.Errorf("expected %d jobs handled, got %d", n, got)
	}
}

func TestDispatcherStop(t *testing.T) {
	d := NewDispatcher(2, 10)
	d.Run()
	d.Stop()

	// After stop, Submit should return false.
	job := Job{Executor: &counterExecutor{count: &atomic.Int64{}, wg: &sync.WaitGroup{}}}
	if d.Submit(job) {
		t.Error("Submit should return false after Stop")
	}
}

func TestJobOnErrorCallback(t *testing.T) {
	d := NewDispatcher(1, 10)
	d.Run()
	defer d.Stop()

	errCh := make(chan error, 1)
	job := Job{
		Executor: &errorExecutor{},
		OnError:  func(err error) { errCh <- err },
	}
	d.Submit(job)

	select {
	case err := <-errCh:
		if err == nil {
			t.Error("expected non-nil error in callback")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for error callback")
	}
}

func TestWorkerSurvivesPanic(t *testing.T) {
	d := NewDispatcher(1, 10)
	d.Run()
	defer d.Stop()

	// First job panics.
	panicDone := make(chan error, 1)
	d.Submit(Job{
		Executor: &panicExecutor{},
		OnError:  func(err error) { panicDone <- err },
	})

	select {
	case <-panicDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for panic recovery")
	}

	// Second job should still be processed by the same worker.
	var count atomic.Int64
	var wg sync.WaitGroup
	wg.Add(1)
	d.Submit(Job{Executor: &counterExecutor{count: &count, wg: &wg}})

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not recover after panic")
	}

	if count.Load() != 1 {
		t.Error("expected follow-up job to be processed")
	}
}

func TestMultipleDispatchers(t *testing.T) {
	// Verify two dispatchers can run independently (no global state).
	d1 := NewDispatcher(2, 10)
	d2 := NewDispatcher(2, 10)
	d1.Run()
	d2.Run()
	defer d1.Stop()
	defer d2.Stop()

	var count1, count2 atomic.Int64
	var wg1, wg2 sync.WaitGroup

	n := 10
	wg1.Add(n)
	wg2.Add(n)

	for i := 0; i < n; i++ {
		d1.Submit(Job{Executor: &counterExecutor{count: &count1, wg: &wg1}})
		d2.Submit(Job{Executor: &counterExecutor{count: &count2, wg: &wg2}})
	}

	done := make(chan struct{})
	go func() {
		wg1.Wait()
		wg2.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out: d1=%d d2=%d", count1.Load(), count2.Load())
	}

	if count1.Load() != int64(n) || count2.Load() != int64(n) {
		t.Errorf("expected %d each, got d1=%d d2=%d", n, count1.Load(), count2.Load())
	}
}

func BenchmarkDispatcherThroughput(b *testing.B) {
	d := NewDispatcher(8, 1000)
	d.Run()
	defer d.Stop()

	var wg sync.WaitGroup
	var count atomic.Int64

	wg.Add(b.N)
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		d.Submit(Job{Executor: &counterExecutor{count: &count, wg: &wg}})
	}

	wg.Wait()
	b.StopTimer()
}
