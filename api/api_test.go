package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"taskq/broker"
	"taskq/client"
)

func setup(t *testing.T) (*broker.Broker, *client.Client) {
	t.Helper()
	b, err := broker.New(broker.WithBackoff(broker.Backoff{Base: 10 * time.Millisecond, Max: 50 * time.Millisecond}))
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(New(b, nil).Handler())
	t.Cleanup(func() {
		b.Close()
		srv.Close()
	})
	return b, client.New(srv.URL)
}

func TestEnqueueLeaseAckOverHTTP(t *testing.T) {
	_, c := setup(t)
	ctx := context.Background()
	j, err := c.Enqueue(ctx, "emails", map[string]string{"to": "a@b.c"}, client.EnqueueOptions{Priority: 3})
	if err != nil || j.ID == "" || j.Priority != 3 {
		t.Fatalf("enqueue: %+v %v", j, err)
	}
	l, ok, err := c.Lease(ctx, "emails", time.Minute, 0)
	if err != nil || !ok || l.ID != j.ID || string(l.Payload) != `{"to":"a@b.c"}` {
		t.Fatalf("lease: %+v %v %v", l, ok, err)
	}
	if err := c.Ack(ctx, l); err != nil {
		t.Fatal(err)
	}
	if err := c.Ack(ctx, l); err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("second ack should 404, got %v", err)
	}
	if _, ok, _ := c.Lease(ctx, "emails", time.Minute, 0); ok {
		t.Fatal("queue should be empty")
	}
}

func TestLongPollReturnsAsSoonAsWorkArrives(t *testing.T) {
	_, c := setup(t)
	ctx := context.Background()
	go func() {
		time.Sleep(100 * time.Millisecond)
		c.Enqueue(ctx, "q", "hello", client.EnqueueOptions{})
	}()
	start := time.Now()
	_, ok, err := c.Lease(ctx, "q", time.Minute, 5*time.Second)
	if err != nil || !ok {
		t.Fatalf("long poll: %v %v", ok, err)
	}
	if d := time.Since(start); d < 80*time.Millisecond || d > 2*time.Second {
		t.Fatalf("long poll took %v", d)
	}
}

func TestValidation(t *testing.T) {
	_, c := setup(t)
	for _, tc := range []struct {
		method, path, body string
		status             int
	}{
		{"POST", "/queues/q/jobs", `{"payload":1,"bogus":true}`, 400},
		{"POST", "/queues/q/jobs", `{"delay_ms":-1}`, 422},
		{"POST", "/queues/q/lease?visibility=forever", ``, 400},
		{"POST", "/queues/q/lease?wait=10m", ``, 400},
		{"POST", "/jobs/nope/ack", `{"attempt":1}`, 404},
		{"GET", "/jobs/nope", ``, 404},
		{"GET", "/stats", ``, 200},
	} {
		req, _ := http.NewRequest(tc.method, c.Base+tc.path, strings.NewReader(tc.body))
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != tc.status {
			t.Errorf("%s %s = %d, want %d", tc.method, tc.path, res.StatusCode, tc.status)
		}
	}
}

func TestWorkerRetriesFlakyJobsAndDeadLettersBadOnes(t *testing.T) {
	b, c := setup(t)
	ctx, cancel := context.WithCancel(context.Background())
	for i := 0; i < 20; i++ {
		c.Enqueue(ctx, "work", map[string]int{"n": i}, client.EnqueueOptions{MaxAttempts: 3})
	}
	c.Enqueue(ctx, "work", "poison", client.EnqueueOptions{MaxAttempts: 2})

	var mu sync.Mutex
	attempts := map[string]int{}
	var done atomic.Int32
	go c.Run(ctx, "work", client.WorkerOptions{Concurrency: 4, Visibility: 5 * time.Second, Wait: 200 * time.Millisecond},
		func(ctx context.Context, j client.Job) error {
			if string(j.Payload) == `"poison"` {
				panic("cannot process poison message") // recovered and reported as failure
			}
			mu.Lock()
			attempts[j.ID]++
			first := attempts[j.ID] == 1
			mu.Unlock()
			if first && len(j.ID)%2 == 0 { // roughly half fail once, then succeed
				return errors.New("transient")
			}
			done.Add(1)
			return nil
		})

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if done.Load() == 20 && len(b.Dead("work")) == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	if done.Load() != 20 {
		t.Fatalf("completed %d/20 jobs", done.Load())
	}
	dead := b.Dead("work")
	if len(dead) != 1 || !strings.Contains(dead[0].LastError, "panic: cannot process poison message") {
		t.Fatalf("dead letters: %+v", dead)
	}
	s := b.Stats()[0]
	if s.Ready != 0 || s.Leased != 0 || s.Acked != 20 {
		t.Fatalf("stats: %+v", s)
	}
}
