package broker

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time          { return c.t }
func (c *clock) advance(d time.Duration) { c.t = c.t.Add(d) }

func newTest(t *testing.T, opts ...Option) (*Broker, *clock) {
	t.Helper()
	c := &clock{t: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)}
	b, err := New(append([]Option{WithClock(c.now), WithBackoff(Backoff{Base: time.Second, Max: 8 * time.Second})}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	return b, c
}

func payload(s string) json.RawMessage { return json.RawMessage(`"` + s + `"`) }

func mustLease(t *testing.T, b *Broker, q string) Job {
	t.Helper()
	j, err := b.Lease(q, 30*time.Second)
	if err != nil {
		t.Fatalf("lease: %v", err)
	}
	return j
}

func TestPriorityThenFIFO(t *testing.T) {
	b, _ := newTest(t)
	for _, p := range []struct {
		name string
		prio int
	}{{"low-1", 0}, {"high-1", 5}, {"low-2", 0}, {"high-2", 5}, {"mid", 2}} {
		b.Enqueue("q", payload(p.name), EnqueueOptions{Priority: p.prio})
	}
	var got []string
	for i := 0; i < 5; i++ {
		var s string
		json.Unmarshal(mustLease(t, b, "q").Payload, &s)
		got = append(got, s)
	}
	want := []string{"high-1", "high-2", "mid", "low-1", "low-2"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("order = %v, want %v", got, want)
		}
	}
	if _, err := b.Lease("q", time.Second); !errors.Is(err, ErrEmptyQueue) {
		t.Fatalf("expected empty queue, got %v", err)
	}
}

func TestDelayedJobs(t *testing.T) {
	b, c := newTest(t)
	b.Enqueue("q", payload("later"), EnqueueOptions{Delay: time.Minute})
	if _, err := b.Lease("q", time.Second); !errors.Is(err, ErrEmptyQueue) {
		t.Fatal("delayed job should not be leasable yet")
	}
	c.advance(time.Minute)
	mustLease(t, b, "q")
}

func TestAckRemovesJob(t *testing.T) {
	b, _ := newTest(t)
	j, _ := b.Enqueue("q", payload("x"), EnqueueOptions{})
	l := mustLease(t, b, "q")
	if err := b.Ack(l.ID, l.Attempts); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Get(j.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("acked job should be gone")
	}
	if err := b.Ack(l.ID, l.Attempts); !errors.Is(err, ErrNotFound) {
		t.Fatalf("double ack: %v", err)
	}
}

func TestRetryWithExponentialBackoffThenDeadLetter(t *testing.T) {
	b, c := newTest(t)
	b.Enqueue("q", payload("flaky"), EnqueueOptions{MaxAttempts: 4})
	for attempt, wantDelay := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second} {
		l := mustLease(t, b, "q")
		if l.Attempts != attempt+1 {
			t.Fatalf("attempt = %d", l.Attempts)
		}
		f, _ := b.Fail(l.ID, l.Attempts, "boom")
		if got := f.RunAt.Sub(c.now()); got != wantDelay {
			t.Fatalf("attempt %d backoff = %v, want %v", attempt+1, got, wantDelay)
		}
		c.advance(wantDelay - time.Millisecond)
		if _, err := b.Lease("q", time.Second); !errors.Is(err, ErrEmptyQueue) {
			t.Fatal("job retried before its backoff elapsed")
		}
		c.advance(time.Millisecond)
	}
	l := mustLease(t, b, "q")
	f, _ := b.Fail(l.ID, l.Attempts, "final failure")
	if f.State != StateDead {
		t.Fatalf("state = %s, want dead", f.State)
	}
	dead := b.Dead("q")
	if len(dead) != 1 || dead[0].LastError != "final failure" {
		t.Fatalf("dead = %+v", dead)
	}
	if n, _ := b.Redrive("q"); n != 1 {
		t.Fatal("redrive should move 1 job")
	}
	if l := mustLease(t, b, "q"); l.Attempts != 1 {
		t.Fatal("redriven job should restart attempts")
	}
}

func TestLeaseExpiryRequeuesAndStaleWorkerIsRejected(t *testing.T) {
	b, c := newTest(t)
	b.Enqueue("q", payload("x"), EnqueueOptions{})
	first, _ := b.Lease("q", 10*time.Second)
	c.advance(10 * time.Second)
	b.Tick() // lease expired -> retried after 1s backoff
	c.advance(time.Second)
	second := mustLease(t, b, "q")
	if second.ID != first.ID || second.Attempts != 2 {
		t.Fatalf("expected re-lease of same job as attempt 2, got %+v", second)
	}
	if err := b.Ack(first.ID, first.Attempts); !errors.Is(err, ErrNotLeased) {
		t.Fatalf("stale worker ack should be rejected, got %v", err)
	}
	if err := b.Ack(second.ID, second.Attempts); err != nil {
		t.Fatal(err)
	}
}

func TestExtendKeepsLeaseAlive(t *testing.T) {
	b, c := newTest(t)
	b.Enqueue("q", payload("long"), EnqueueOptions{})
	l, _ := b.Lease("q", 10*time.Second)
	for i := 0; i < 5; i++ {
		c.advance(8 * time.Second)
		if _, err := b.Extend(l.ID, l.Attempts, 10*time.Second); err != nil {
			t.Fatal(err)
		}
		b.Tick()
	}
	if err := b.Ack(l.ID, l.Attempts); err != nil {
		t.Fatalf("lease should still be held: %v", err)
	}
}

func TestStats(t *testing.T) {
	b, _ := newTest(t)
	b.Enqueue("a", nil, EnqueueOptions{})
	b.Enqueue("a", nil, EnqueueOptions{Delay: time.Hour})
	b.Enqueue("b", nil, EnqueueOptions{})
	mustLease(t, b, "b")
	s := b.Stats()
	if len(s) != 2 || s[0].Ready != 1 || s[0].Delayed != 1 || s[1].Leased != 1 || s[0].Enqueued != 2 {
		t.Fatalf("stats = %+v", s)
	}
}

func TestWALRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.wal")
	open := func() *Broker {
		w, err := OpenWAL(path, true)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := newTest(t, WithWAL(w))
		return b
	}
	b := open()
	b.Enqueue("q", payload("acked"), EnqueueOptions{})
	b.Enqueue("q", payload("in-flight"), EnqueueOptions{})
	b.Enqueue("q", payload("waiting"), EnqueueOptions{})
	l := mustLease(t, b, "q")
	b.Ack(l.ID, l.Attempts)
	mustLease(t, b, "q") // in-flight when we "crash"
	b.Close()

	// Simulate a crash in the middle of writing a record.
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	f.WriteString(`{"op":"put","job":{"id":"tor`)
	f.Close()

	b2 := open()
	var got []string
	for {
		j, err := b2.Lease("q", time.Second)
		if err != nil {
			break
		}
		var s string
		json.Unmarshal(j.Payload, &s)
		got = append(got, s)
	}
	if len(got) != 2 || got[0] != "in-flight" || got[1] != "waiting" {
		t.Fatalf("recovered %v, want [in-flight waiting] in FIFO order", got)
	}
}

func TestWALCompaction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.wal")
	w, _ := OpenWAL(path, false)
	b, _ := newTest(t, WithWAL(w))
	for i := 0; i < 100; i++ {
		b.Enqueue("q", payload("x"), EnqueueOptions{})
		l := mustLease(t, b, "q")
		b.Ack(l.ID, l.Attempts)
	}
	b.Enqueue("q", payload("survivor"), EnqueueOptions{})
	before, _ := os.Stat(path)
	if err := b.Compact(); err != nil {
		t.Fatal(err)
	}
	after, _ := os.Stat(path)
	if after.Size() >= before.Size()/50 {
		t.Fatalf("compaction did not shrink the log: %d -> %d", before.Size(), after.Size())
	}
	b.Enqueue("q", payload("after-compaction"), EnqueueOptions{})
	b.Close()
	w2, _ := OpenWAL(path, false)
	b2, _ := newTest(t, WithWAL(w2))
	if s := b2.Stats(); len(s) != 1 || s[0].Ready != 2 {
		t.Fatalf("after reopen: %+v", s)
	}
}

func TestConcurrentWorkersProcessEachJobOnce(t *testing.T) {
	b, _ := newTest(t)
	const n = 2000
	for i := 0; i < n; i++ {
		b.Enqueue("q", nil, EnqueueOptions{Priority: i % 7})
	}
	var mu sync.Mutex
	seen := map[string]int{}
	var wg sync.WaitGroup
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				j, err := b.Lease("q", time.Minute)
				if err != nil {
					return
				}
				mu.Lock()
				seen[j.ID]++
				mu.Unlock()
				if err := b.Ack(j.ID, j.Attempts); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	if len(seen) != n {
		t.Fatalf("processed %d distinct jobs, want %d", len(seen), n)
	}
	for id, c := range seen {
		if c != 1 {
			t.Fatalf("job %s processed %d times", id, c)
		}
	}
}

func TestBackoffCap(t *testing.T) {
	bo := Backoff{Base: time.Second, Max: 10 * time.Second}
	for attempt, want := range map[int]time.Duration{1: time.Second, 2: 2 * time.Second, 4: 8 * time.Second, 5: 10 * time.Second, 50: 10 * time.Second} {
		if got := bo.Delay(attempt); got != want {
			t.Fatalf("Delay(%d) = %v, want %v", attempt, got, want)
		}
	}
}
