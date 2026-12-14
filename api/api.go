// Package api exposes a Broker over HTTP/JSON.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"taskq/broker"
)

const maxBody = 1 << 20

type Server struct {
	b   *broker.Broker
	log *slog.Logger
}

func New(b *broker.Broker, log *slog.Logger) *Server {
	return &Server{b: b, log: log}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, s.b.Stats())
	})
	mux.HandleFunc("POST /queues/{queue}/jobs", s.enqueue)
	mux.HandleFunc("POST /queues/{queue}/lease", s.lease)
	mux.HandleFunc("GET /queues/{queue}/dead", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, s.b.Dead(r.PathValue("queue")))
	})
	mux.HandleFunc("POST /queues/{queue}/redrive", func(w http.ResponseWriter, r *http.Request) {
		n, err := s.b.Redrive(r.PathValue("queue"))
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]int{"redriven": n})
	})
	mux.HandleFunc("GET /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		j, err := s.b.Get(r.PathValue("id"))
		if err != nil {
			writeError(w, http.StatusNotFound, err)
			return
		}
		writeJSON(w, http.StatusOK, j)
	})
	mux.HandleFunc("POST /jobs/{id}/ack", s.ack)
	mux.HandleFunc("POST /jobs/{id}/fail", s.fail)
	mux.HandleFunc("POST /jobs/{id}/extend", s.extend)
	return s.logging(mux)
}

type enqueueRequest struct {
	Payload     json.RawMessage `json:"payload"`
	Priority    int             `json:"priority"`
	DelayMS     int64           `json:"delay_ms"`
	MaxAttempts int             `json:"max_attempts"`
}

func (s *Server) enqueue(w http.ResponseWriter, r *http.Request) {
	var req enqueueRequest
	if !decode(w, r, &req) {
		return
	}
	if req.DelayMS < 0 || req.MaxAttempts < 0 {
		writeError(w, http.StatusUnprocessableEntity, errors.New("delay_ms and max_attempts must not be negative"))
		return
	}
	j, err := s.b.Enqueue(r.PathValue("queue"), req.Payload, broker.EnqueueOptions{
		Priority: req.Priority, Delay: time.Duration(req.DelayMS) * time.Millisecond, MaxAttempts: req.MaxAttempts,
	})
	switch {
	case errors.Is(err, broker.ErrBadQueue):
		writeError(w, http.StatusUnprocessableEntity, err)
	case errors.Is(err, broker.ErrClosed):
		writeError(w, http.StatusServiceUnavailable, err)
	case err != nil:
		writeError(w, http.StatusInternalServerError, err)
	default:
		writeJSON(w, http.StatusCreated, j)
	}
}

// lease: ?visibility=30s&wait=10s. 200 with a job, or 204 if none arrived in time.
func (s *Server) lease(w http.ResponseWriter, r *http.Request) {
	visibility, err := durationParam(r, "visibility", 30*time.Second, time.Hour)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	wait, err := durationParam(r, "wait", 0, 30*time.Second)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), wait)
	defer cancel()
	var j broker.Job
	if wait > 0 {
		j, err = s.b.LeaseWait(ctx, r.PathValue("queue"), visibility)
	} else {
		j, err = s.b.Lease(r.PathValue("queue"), visibility)
	}
	switch {
	case errors.Is(err, broker.ErrEmptyQueue):
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, broker.ErrClosed):
		writeError(w, http.StatusServiceUnavailable, err)
	case err != nil:
		writeError(w, http.StatusInternalServerError, err)
	default:
		writeJSON(w, http.StatusOK, j)
	}
}

type leaseToken struct {
	Attempt      int    `json:"attempt"`
	Error        string `json:"error"`
	VisibilityMS int64  `json:"visibility_ms"`
}

func (s *Server) ack(w http.ResponseWriter, r *http.Request) {
	var t leaseToken
	if !decode(w, r, &t) {
		return
	}
	if err := s.b.Ack(r.PathValue("id"), t.Attempt); err != nil {
		writeBrokerError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) fail(w http.ResponseWriter, r *http.Request) {
	var t leaseToken
	if !decode(w, r, &t) {
		return
	}
	j, err := s.b.Fail(r.PathValue("id"), t.Attempt, t.Error)
	if err != nil {
		writeBrokerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, j)
}

func (s *Server) extend(w http.ResponseWriter, r *http.Request) {
	var t leaseToken
	if !decode(w, r, &t) {
		return
	}
	if t.VisibilityMS <= 0 {
		t.VisibilityMS = 30_000
	}
	j, err := s.b.Extend(r.PathValue("id"), t.Attempt, time.Duration(t.VisibilityMS)*time.Millisecond)
	if err != nil {
		writeBrokerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, j)
}

// ---- helpers -----------------------------------------------------------------

func writeBrokerError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, broker.ErrNotFound):
		writeError(w, http.StatusNotFound, err)
	case errors.Is(err, broker.ErrNotLeased):
		writeError(w, http.StatusConflict, err)
	default:
		writeError(w, http.StatusInternalServerError, err)
	}
}

func durationParam(r *http.Request, name string, def, max time.Duration) (time.Duration, error) {
	raw := r.URL.Query().Get(name)
	if raw == "" {
		return def, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		if ms, err2 := strconv.Atoi(raw); err2 == nil {
			d = time.Duration(ms) * time.Millisecond
		} else {
			return 0, errors.New(name + ": expected a duration like 30s or 500ms")
		}
	}
	if d < 0 || d > max {
		return 0, errors.New(name + " out of range (max " + max.String() + ")")
	}
	return d, nil
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeError(w, http.StatusBadRequest, errors.New("invalid JSON: "+err.Error()))
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

type recorder struct {
	http.ResponseWriter
	status int
}

func (r *recorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (s *Server) logging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &recorder{ResponseWriter: w, status: 200}
		next.ServeHTTP(rec, r)
		if s.log != nil {
			s.log.Debug("request", "method", r.Method, "path", r.URL.Path, "status", rec.status, "dur", time.Since(start))
		}
	})
}
