// Package broker implements an in-memory, WAL-backed job queue with priorities,
// delayed jobs, visibility timeouts (leases), retries with exponential backoff,
// and dead-letter queues.
package broker

import (
	"encoding/json"
	"time"
)

// State is the lifecycle stage of a job.
type State string

const (
	StatePending  State = "pending"  // waiting (possibly delayed) to be leased
	StateLeased   State = "leased"   // handed to a worker, not yet acked
	StateDead     State = "dead"     // exhausted its retries
	StateComplete State = "complete" // acked (only reported in responses; never stored)
)

// Job is a unit of work.
type Job struct {
	ID          string          `json:"id"`
	Queue       string          `json:"queue"`
	Payload     json.RawMessage `json:"payload"`
	Priority    int             `json:"priority"`
	State       State           `json:"state"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	RunAt       time.Time       `json:"run_at"`
	LeaseUntil  time.Time       `json:"lease_until,omitempty"`
	LastError   string          `json:"last_error,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	seq         uint64
	index       int // position in whichever heap holds it (-1 if none)
}

func (j *Job) clone() Job {
	c := *j
	c.index = -1
	return c
}

// EnqueueOptions control how a job is scheduled.
type EnqueueOptions struct {
	Priority    int           // higher runs first
	Delay       time.Duration // earliest start
	MaxAttempts int           // default 5
}

// readyHeap orders runnable jobs: highest priority first, then FIFO.
type readyHeap []*Job

func (h readyHeap) Len() int { return len(h) }
func (h readyHeap) Less(i, j int) bool {
	if h[i].Priority != h[j].Priority {
		return h[i].Priority > h[j].Priority
	}
	return h[i].seq < h[j].seq
}
func (h readyHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *readyHeap) Push(x any) {
	j := x.(*Job)
	j.index = len(*h)
	*h = append(*h, j)
}
func (h *readyHeap) Pop() any {
	old := *h
	n := len(old)
	j := old[n-1]
	old[n-1] = nil
	j.index = -1
	*h = old[:n-1]
	return j
}

// timeHeap orders jobs by a deadline (RunAt for delayed jobs, LeaseUntil for leased ones).
type timeHeap struct {
	jobs []*Job
	key  func(*Job) time.Time
}

func (h *timeHeap) Len() int { return len(h.jobs) }
func (h *timeHeap) Less(i, j int) bool {
	a, b := h.key(h.jobs[i]), h.key(h.jobs[j])
	if a.Equal(b) {
		return h.jobs[i].seq < h.jobs[j].seq
	}
	return a.Before(b)
}
func (h *timeHeap) Swap(i, j int) {
	h.jobs[i], h.jobs[j] = h.jobs[j], h.jobs[i]
	h.jobs[i].index = i
	h.jobs[j].index = j
}
func (h *timeHeap) Push(x any) {
	j := x.(*Job)
	j.index = len(h.jobs)
	h.jobs = append(h.jobs, j)
}
func (h *timeHeap) Pop() any {
	n := len(h.jobs)
	j := h.jobs[n-1]
	h.jobs[n-1] = nil
	j.index = -1
	h.jobs = h.jobs[:n-1]
	return j
}
func (h *timeHeap) peek() *Job {
	if len(h.jobs) == 0 {
		return nil
	}
	return h.jobs[0]
}
