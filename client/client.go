// Package client is a Go client and worker runtime for the taskq HTTP API.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"runtime/debug"
	"sync"
	"time"
)

// Job mirrors the server's job representation.
type Job struct {
	ID          string          `json:"id"`
	Queue       string          `json:"queue"`
	Payload     json.RawMessage `json:"payload"`
	Priority    int             `json:"priority"`
	State       string          `json:"state"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	LastError   string          `json:"last_error"`
}

type Client struct {
	Base string
	HTTP *http.Client
}

func New(base string) *Client {
	return &Client{Base: base, HTTP: &http.Client{Timeout: 60 * time.Second}}
}

func (c *Client) do(ctx context.Context, method, path string, body, out any) (int, error) {
	var rd io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		rd = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.Base+path, rd)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.HTTP.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	if res.StatusCode >= 400 {
		var e struct{ Error string }
		_ = json.NewDecoder(res.Body).Decode(&e)
		return res.StatusCode, fmt.Errorf("taskq: %s %s: %d %s", method, path, res.StatusCode, e.Error)
	}
	if out != nil && res.StatusCode != http.StatusNoContent {
		return res.StatusCode, json.NewDecoder(res.Body).Decode(out)
	}
	return res.StatusCode, nil
}

type EnqueueOptions struct {
	Priority    int
	Delay       time.Duration
	MaxAttempts int
}

func (c *Client) Enqueue(ctx context.Context, queue string, payload any, opt EnqueueOptions) (Job, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return Job{}, err
	}
	body := map[string]any{"payload": json.RawMessage(raw), "priority": opt.Priority,
		"delay_ms": opt.Delay.Milliseconds(), "max_attempts": opt.MaxAttempts}
	var j Job
	_, err = c.do(ctx, http.MethodPost, "/queues/"+url.PathEscape(queue)+"/jobs", body, &j)
	return j, err
}

// Lease long-polls for up to `wait`. ok is false if no job arrived.
func (c *Client) Lease(ctx context.Context, queue string, visibility, wait time.Duration) (job Job, ok bool, err error) {
	path := fmt.Sprintf("/queues/%s/lease?visibility=%s&wait=%s", url.PathEscape(queue), visibility, wait)
	status, err := c.do(ctx, http.MethodPost, path, nil, &job)
	return job, err == nil && status == http.StatusOK, err
}

func (c *Client) Ack(ctx context.Context, j Job) error {
	_, err := c.do(ctx, http.MethodPost, "/jobs/"+j.ID+"/ack", map[string]int{"attempt": j.Attempts}, nil)
	return err
}

func (c *Client) Fail(ctx context.Context, j Job, reason string) error {
	_, err := c.do(ctx, http.MethodPost, "/jobs/"+j.ID+"/fail", map[string]any{"attempt": j.Attempts, "error": reason}, nil)
	return err
}

func (c *Client) Extend(ctx context.Context, j Job, visibility time.Duration) error {
	_, err := c.do(ctx, http.MethodPost, "/jobs/"+j.ID+"/extend",
		map[string]any{"attempt": j.Attempts, "visibility_ms": visibility.Milliseconds()}, nil)
	return err
}

// Handler processes one job. Returning an error (or panicking) fails the attempt.
type Handler func(ctx context.Context, j Job) error

// WorkerOptions tune Run.
type WorkerOptions struct {
	Concurrency int           // parallel jobs (default 4)
	Visibility  time.Duration // lease length; heartbeats renew at 1/3 of it (default 30s)
	Wait        time.Duration // long-poll duration (default 10s)
}

// Run processes jobs from `queue` until ctx is cancelled. In-flight jobs finish before it returns.
func (c *Client) Run(ctx context.Context, queue string, opt WorkerOptions, h Handler) error {
	if opt.Concurrency <= 0 {
		opt.Concurrency = 4
	}
	if opt.Visibility <= 0 {
		opt.Visibility = 30 * time.Second
	}
	if opt.Wait <= 0 {
		opt.Wait = 10 * time.Second
	}
	var wg sync.WaitGroup
	for i := 0; i < opt.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				j, ok, err := c.Lease(ctx, queue, opt.Visibility, opt.Wait)
				if err != nil {
					if ctx.Err() == nil {
						time.Sleep(time.Second) // server unavailable: back off
					}
					continue
				}
				if ok {
					c.process(j, opt, h)
				}
			}
		}()
	}
	wg.Wait()
	return nil
}

func (c *Client) process(j Job, opt WorkerOptions, h Handler) {
	// Jobs get their own context so shutdown doesn't abort work mid-way.
	jobCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { // heartbeat: keep the lease alive while the handler runs
		t := time.NewTicker(opt.Visibility / 3)
		defer t.Stop()
		for {
			select {
			case <-jobCtx.Done():
				return
			case <-t.C:
				_ = c.Extend(jobCtx, j, opt.Visibility)
			}
		}
	}()
	err := safeCall(jobCtx, h, j)
	cancel()
	bg := context.Background()
	if err != nil {
		_ = c.Fail(bg, j, err.Error())
	} else {
		_ = c.Ack(bg, j)
	}
}

func safeCall(ctx context.Context, h Handler, j Job) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v\n%s", r, debug.Stack())
		}
	}()
	return h(ctx, j)
}
