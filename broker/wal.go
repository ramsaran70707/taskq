package broker

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

// WAL is an append-only log of job changes, one JSON record per line.
// Replaying it yields the latest state of every live job; a torn final line
// (crash mid-write) is ignored.
type WAL struct {
	mu      sync.Mutex
	path    string
	f       *os.File
	w       *bufio.Writer
	sync    bool
	records int
}

type walRecord struct {
	Op  string `json:"op"` // "put" or "del"
	Job *Job   `json:"job,omitempty"`
	ID  string `json:"id,omitempty"`
	Seq uint64 `json:"seq,omitempty"`
}

// OpenWAL opens (or creates) a log file. With syncEveryWrite, each record is fsynced.
func OpenWAL(path string, syncEveryWrite bool) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &WAL{path: path, f: f, w: bufio.NewWriter(f), sync: syncEveryWrite}, nil
}

func (w *WAL) append(r walRecord) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if _, err := w.w.Write(append(data, '\n')); err != nil {
		return err
	}
	if err := w.w.Flush(); err != nil {
		return err
	}
	w.records++
	if w.sync {
		return w.f.Sync()
	}
	return nil
}

func (w *WAL) Put(j *Job) error       { return w.append(walRecord{Op: "put", Job: j, Seq: j.seq}) }
func (w *WAL) Delete(id string) error { return w.append(walRecord{Op: "del", ID: id}) }

// Records reports how many records were appended since open or the last rewrite.
func (w *WAL) Records() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.records
}

// Replay reads the log and returns the live jobs in original enqueue order.
func (w *WAL) Replay() ([]Job, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	f, err := os.Open(w.path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	live := map[string]Job{}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 16*1024*1024)
	line := 0
	var pendingErr error
	for sc.Scan() {
		line++
		if pendingErr != nil { // a bad line followed by more data is real corruption
			return nil, pendingErr
		}
		var r walRecord
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			pendingErr = fmt.Errorf("wal %s: corrupt record on line %d: %w", w.path, line, err)
			continue
		}
		switch r.Op {
		case "put":
			if r.Job == nil {
				return nil, fmt.Errorf("wal: put without job on line %d", line)
			}
			j := *r.Job
			j.seq = r.Seq
			j.index = -1
			live[j.ID] = j
		case "del":
			delete(live, r.ID)
		default:
			return nil, fmt.Errorf("wal: unknown op %q on line %d", r.Op, line)
		}
	}
	if err := sc.Err(); err != nil && !errors.Is(err, bufio.ErrTooLong) {
		return nil, err
	}
	jobs := make([]Job, 0, len(live))
	for _, j := range live {
		jobs = append(jobs, j)
	}
	sort.Slice(jobs, func(a, b int) bool { return jobs[a].seq < jobs[b].seq })
	return jobs, nil
}

// Rewrite atomically replaces the log with one put per live job.
func (w *WAL) Rewrite(jobs []*Job) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	tmp, err := os.CreateTemp(filepath.Dir(w.path), ".wal-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	bw := bufio.NewWriter(tmp)
	for _, j := range jobs {
		data, err := json.Marshal(walRecord{Op: "put", Job: j, Seq: j.seq})
		if err != nil {
			tmp.Close()
			return err
		}
		bw.Write(append(data, '\n'))
	}
	if err := bw.Flush(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	tmp.Close()
	if err := os.Rename(tmp.Name(), w.path); err != nil {
		return err
	}
	w.f.Close()
	f, err := os.OpenFile(w.path, os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	w.f, w.w, w.records = f, bufio.NewWriter(f), len(jobs)
	return nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.w.Flush(); err != nil {
		return err
	}
	return w.f.Close()
}
