// Command taskq runs the job queue server.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"taskq/api"
	"taskq/broker"
)

func main() {
	addr := flag.String("addr", ":7070", "listen address")
	walPath := flag.String("wal", "taskq.wal", "write-ahead log path (empty = in-memory only)")
	fsync := flag.Bool("fsync", false, "fsync every WAL write (durable, slower)")
	compactAt := flag.Int("compact-at", 100_000, "rewrite the WAL after this many records")
	debug := flag.Bool("debug", false, "log every request")
	flag.Parse()

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level}))

	var opts []broker.Option
	var wal *broker.WAL
	if *walPath != "" {
		var err error
		wal, err = broker.OpenWAL(*walPath, *fsync)
		if err != nil {
			log.Error("opening WAL", "err", err)
			os.Exit(1)
		}
		opts = append(opts, broker.WithWAL(wal))
	}
	b, err := broker.New(opts...)
	if err != nil {
		log.Error("recovering from WAL", "err", err)
		os.Exit(1)
	}
	for _, s := range b.Stats() {
		log.Info("recovered queue", "queue", s.Queue, "ready", s.Ready, "delayed", s.Delayed, "dead", s.Dead)
	}

	srv := &http.Server{
		Addr:              *addr,
		Handler:           api.New(b, log).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      45 * time.Second, // > max long-poll wait
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		t := time.NewTicker(100 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				b.Tick()
				if wal != nil && wal.Records() > *compactAt {
					if err := b.Compact(); err != nil {
						log.Error("compacting WAL", "err", err)
					} else {
						log.Info("compacted WAL")
					}
				}
			}
		}
	}()

	go func() {
		log.Info("taskq listening", "addr", *addr, "wal", *walPath)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("server", "err", err)
			stop()
		}
	}()

	<-ctx.Done()
	log.Info("shutting down")
	_ = b.Close() // wakes long-polling workers
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}
