package qasirworker

// ExecutorInterface defines the contract for job execution.
// Any struct that implements Handle() can be dispatched as a job.
type ExecutorInterface interface {
	Handle() error
}

// Job represents the job to be run.
type Job struct {
	Executor ExecutorInterface
	OnError  func(error) // optional error callback
}

// SetExecutor sets the executor for the job.
func (j *Job) SetExecutor(exec ExecutorInterface) {
	j.Executor = exec
}
