package broker

import (
	"container/heap"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"
	"sync"
	"time"
)

var (
	ErrNotFound    = errors.New("job not found")
	ErrNotLeased   = errors.New("job is not leased by this token")
	ErrBadQueue    = errors.New("queue name must be 1-64 characters")
	ErrEmptyQueue  = errors.New("no job available")
	ErrClosed      = errors.New("broker is closed")
	defaultBackoff = Backoff{Base: time.Second, Max: 10 * time.Minute}
)

// Backoff computes retry delays: Base * 2^(attempt-1), capped at Max.
type Backoff struct {
	Base, Max time.Duration
}

func (b Backoff) Delay(attempt int) time.Duration {
	d := b.Base
	for i := 1; i < attempt && d < b.Max; i++ {
		d *= 2
	}
	if d > b.Max {
		d = b.Max
	}
	return d
}

type queue struct {
	ready   readyHeap
	delayed *timeHeap
	dead    []*Job
}

// Stats describes one queue.
type Stats struct {
	Queue    string `json:"queue"`
	Ready    int    `json:"ready"`
	Delayed  int    `json:"delayed"`
	Leased   int    `json:"leased"`
	Dead     int    `json:"dead"`
	Enqueued uint64 `json:"enqueued_total"`
	Acked    uint64 `json:"acked_total"`
	Failed   uint64 `json:"failed_total"`
}

// Broker is safe for concurrent use.
type Broker struct {
	mu       sync.Mutex
	queues   map[string]*queue
	jobs     map[string]*Job
	leased   *timeHeap
	counters map[string]*Stats
	seq      uint64
	now      func() time.Time
	backoff  Backoff
	wal      *WAL
	notify   chan struct{} // closed and replaced whenever work becomes available
	closed   bool
}

type Option func(*Broker)

func WithClock(now func() time.Time) Option { return func(b *Broker) { b.now = now } }
func WithBackoff(bo Backoff) Option         { return func(b *Broker) { b.backoff = bo } }
func WithWAL(w *WAL) Option                 { return func(b *Broker) { b.wal = w } }

func New(opts ...Option) (*Broker, error) {
	b := &Broker{
		queues:   map[string]*queue{},
		jobs:     map[string]*Job{},
		leased:   &timeHeap{key: func(j *Job) time.Time { return j.LeaseUntil }},
		counters: map[string]*Stats{},
		now:      time.Now,
		backoff:  defaultBackoff,
		notify:   make(chan struct{}),
	}
	for _, o := range opts {
		o(b)
	}
	if b.wal != nil {
		jobs, err := b.wal.Replay()
		if err != nil {
			return nil, err
		}
		for _, j := range jobs {
			j := j
			if j.State == StateLeased { // the worker's lease died with the old process
				j.State = StatePending
				j.LeaseUntil = time.Time{}
			}
			b.insert(&j)
		}
	}
	return b, nil
}

func newID() string {
	var buf [12]byte
	_, _ = rand.Read(buf[:])
	return hex.EncodeToString(buf[:])
}

func (b *Broker) q(name string) *queue {
	q, ok := b.queues[name]
	if !ok {
		q = &queue{delayed: &timeHeap{key: func(j *Job) time.Time { return j.RunAt }}}
		b.queues[name] = q
		b.counters[name] = &Stats{Queue: name}
	}
	return q
}

// insert places a job into the right structure for its state (no WAL write).
func (b *Broker) insert(j *Job) {
	if j.seq == 0 {
		b.seq++
		j.seq = b.seq
	} else if j.seq > b.seq {
		b.seq = j.seq // keep FIFO order across restarts
	}
	q := b.q(j.Queue)
	b.jobs[j.ID] = j
	switch j.State {
	case StateDead:
		q.dead = append(q.dead, j)
	case StateLeased:
		heap.Push(b.leased, j)
	default:
		if j.RunAt.After(b.now()) {
			heap.Push(q.delayed, j)
		} else {
			heap.Push(&q.ready, j)
		}
	}
}

func (b *Broker) wake() {
	close(b.notify)
	b.notify = make(chan struct{})
}

func (b *Broker) persist(j *Job) error {
	if b.wal == nil {
		return nil
	}
	return b.wal.Put(j)
}

// Enqueue adds a job and returns a copy of it.
func (b *Broker) Enqueue(queueName string, payload json.RawMessage, opt EnqueueOptions) (Job, error) {
	if len(queueName) == 0 || len(queueName) > 64 {
		return Job{}, ErrBadQueue
	}
	if len(payload) == 0 {
		payload = json.RawMessage("null")
	}
	if opt.MaxAttempts <= 0 {
		opt.MaxAttempts = 5
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return Job{}, ErrClosed
	}
	now := b.now()
	b.seq++
	j := &Job{
		ID: newID(), Queue: queueName, Payload: payload, Priority: opt.Priority, State: StatePending,
		MaxAttempts: opt.MaxAttempts, RunAt: now.Add(opt.Delay), CreatedAt: now, index: -1, seq: b.seq,
	}
	if err := b.persist(j); err != nil {
		return Job{}, err
	}
	b.insert(j)
	b.counters[queueName].Enqueued++
	if opt.Delay <= 0 {
		b.wake()
	}
	return j.clone(), nil
}

// Lease hands out the best ready job for `visibility`. The job reappears if not
// acked in time. Returns ErrEmptyQueue if nothing is ready.
func (b *Broker) Lease(queueName string, visibility time.Duration) (Job, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.tickLocked()
	q, ok := b.queues[queueName]
	if !ok || q.ready.Len() == 0 {
		return Job{}, ErrEmptyQueue
	}
	j := heap.Pop(&q.ready).(*Job)
	j.State = StateLeased
	j.Attempts++
	j.LeaseUntil = b.now().Add(visibility)
	heap.Push(b.leased, j)
	if err := b.persist(j); err != nil {
		return Job{}, err
	}
	return j.clone(), nil
}

// LeaseWait long-polls: it blocks until a job is available, ctx is done, or the broker closes.
func (b *Broker) LeaseWait(ctx context.Context, queueName string, visibility time.Duration) (Job, error) {
	for {
		b.mu.Lock()
		ch := b.notify
		closed := b.closed
		b.mu.Unlock()
		if closed {
			return Job{}, ErrClosed
		}
		j, err := b.Lease(queueName, visibility)
		if !errors.Is(err, ErrEmptyQueue) {
			return j, err
		}
		select {
		case <-ctx.Done():
			return Job{}, ErrEmptyQueue
		case <-ch:
		case <-time.After(250 * time.Millisecond): // re-check delayed jobs and expired leases
		}
	}
}

func (b *Broker) leasedJob(id string, attempt int) (*Job, error) {
	j, ok := b.jobs[id]
	if !ok {
		return nil, ErrNotFound
	}
	// The attempt number acts as a lease token: a worker whose lease expired
	// (and was re-leased to someone else) can't ack or fail the new attempt.
	if j.State != StateLeased || j.Attempts != attempt {
		return nil, ErrNotLeased
	}
	return j, nil
}

// Ack marks a leased job as done and deletes it.
func (b *Broker) Ack(id string, attempt int) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	j, err := b.leasedJob(id, attempt)
	if err != nil {
		return err
	}
	if b.wal != nil {
		if err := b.wal.Delete(id); err != nil {
			return err
		}
	}
	heap.Remove(b.leased, j.index)
	delete(b.jobs, id)
	b.counters[j.Queue].Acked++
	return nil
}

// Fail records an error; the job is retried with backoff or moved to the dead-letter queue.
func (b *Broker) Fail(id string, attempt int, reason string) (Job, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	j, err := b.leasedJob(id, attempt)
	if err != nil {
		return Job{}, err
	}
	heap.Remove(b.leased, j.index)
	b.retryLocked(j, reason)
	return j.clone(), b.persist(j)
}

func (b *Broker) retryLocked(j *Job, reason string) {
	j.LastError = reason
	j.LeaseUntil = time.Time{}
	b.counters[j.Queue].Failed++
	q := b.q(j.Queue)
	if j.Attempts >= j.MaxAttempts {
		j.State = StateDead
		q.dead = append(q.dead, j)
		return
	}
	j.State = StatePending
	j.RunAt = b.now().Add(b.backoff.Delay(j.Attempts))
	heap.Push(q.delayed, j)
}

// Tick promotes due delayed jobs and reclaims expired leases. It runs
// automatically on Lease; servers also call it periodically.
func (b *Broker) Tick() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.tickLocked()
}

func (b *Broker) tickLocked() {
	now := b.now()
	woke := false
	for j := b.leased.peek(); j != nil && !j.LeaseUntil.After(now); j = b.leased.peek() {
		heap.Pop(b.leased)
		b.retryLocked(j, "lease expired")
		_ = b.persist(j)
	}
	for _, q := range b.queues {
		for j := q.delayed.peek(); j != nil && !j.RunAt.After(now); j = q.delayed.peek() {
			heap.Pop(q.delayed)
			heap.Push(&q.ready, j)
			woke = true
		}
	}
	if woke {
		b.wake()
	}
}

// Extend pushes a lease deadline out (heartbeat for long-running jobs).
func (b *Broker) Extend(id string, attempt int, visibility time.Duration) (Job, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	j, err := b.leasedJob(id, attempt)
	if err != nil {
		return Job{}, err
	}
	j.LeaseUntil = b.now().Add(visibility)
	heap.Fix(b.leased, j.index)
	return j.clone(), b.persist(j)
}

// Get returns a job by id.
func (b *Broker) Get(id string) (Job, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	j, ok := b.jobs[id]
	if !ok {
		return Job{}, ErrNotFound
	}
	return j.clone(), nil
}

// Dead lists dead-lettered jobs of a queue.
func (b *Broker) Dead(queueName string) []Job {
	b.mu.Lock()
	defer b.mu.Unlock()
	q, ok := b.queues[queueName]
	if !ok {
		return nil
	}
	out := make([]Job, len(q.dead))
	for i, j := range q.dead {
		out[i] = j.clone()
	}
	return out
}

// Redrive moves all dead jobs of a queue back to pending with fresh attempts.
func (b *Broker) Redrive(queueName string) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	q, ok := b.queues[queueName]
	if !ok {
		return 0, nil
	}
	n := len(q.dead)
	for _, j := range q.dead {
		j.State = StatePending
		j.Attempts = 0
		j.RunAt = b.now()
		heap.Push(&q.ready, j)
		if err := b.persist(j); err != nil {
			return 0, err
		}
	}
	q.dead = nil
	if n > 0 {
		b.wake()
	}
	return n, nil
}

// Stats reports per-queue counts, sorted by queue name.
func (b *Broker) Stats() []Stats {
	b.mu.Lock()
	defer b.mu.Unlock()
	leased := map[string]int{}
	for _, j := range b.leased.jobs {
		leased[j.Queue]++
	}
	out := make([]Stats, 0, len(b.queues))
	for name, q := range b.queues {
		s := *b.counters[name]
		s.Ready, s.Delayed, s.Dead, s.Leased = q.ready.Len(), q.delayed.Len(), len(q.dead), leased[name]
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Queue < out[j].Queue })
	return out
}

// Compact rewrites the WAL so it holds only live jobs.
func (b *Broker) Compact() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.wal == nil {
		return nil
	}
	jobs := make([]*Job, 0, len(b.jobs))
	for _, j := range b.jobs {
		jobs = append(jobs, j)
	}
	sort.Slice(jobs, func(i, j int) bool { return jobs[i].seq < jobs[j].seq })
	return b.wal.Rewrite(jobs)
}

// Close stops accepting work and wakes long-pollers.
func (b *Broker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	b.closed = true
	b.wake()
	if b.wal != nil {
		return b.wal.Close()
	}
	return nil
}
