// Command worker is an example consumer: it "sends emails" from the emails queue,
// failing randomly to demonstrate retries, backoff and dead-lettering.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"syscall"
	"time"

	"taskq/client"
)

type email struct {
	To      string `json:"to"`
	Subject string `json:"subject"`
}

func main() {
	server := flag.String("server", "http://localhost:7070", "taskq server URL")
	queue := flag.String("queue", "emails", "queue to consume")
	concurrency := flag.Int("concurrency", 4, "parallel jobs")
	failRate := flag.Float64("fail-rate", 0.3, "fraction of jobs that fail (demo)")
	seed := flag.Int("seed", 5, "enqueue this many demo jobs at startup (0 = none)")
	flag.Parse()

	c := client.New(*server)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	for i := 0; i < *seed; i++ {
		e := email{To: "user" + string(rune('a'+i)) + "@example.com", Subject: "Welcome!"}
		if _, err := c.Enqueue(ctx, *queue, e, client.EnqueueOptions{Priority: i % 3, MaxAttempts: 3}); err != nil {
			log.Fatalf("enqueue: %v", err)
		}
	}

	log.Printf("worker consuming %q with concurrency %d", *queue, *concurrency)
	err := c.Run(ctx, *queue, client.WorkerOptions{Concurrency: *concurrency, Visibility: 10 * time.Second},
		func(ctx context.Context, j client.Job) error {
			var e email
			if err := json.Unmarshal(j.Payload, &e); err != nil {
				return err
			}
			time.Sleep(time.Duration(100+rand.Intn(400)) * time.Millisecond) // simulate work
			if rand.Float64() < *failRate {
				log.Printf("✗ job %s attempt %d/%d: SMTP timeout for %s", j.ID[:8], j.Attempts, j.MaxAttempts, e.To)
				return errors.New("smtp timeout")
			}
			log.Printf("✓ job %s sent %q to %s (priority %d)", j.ID[:8], e.Subject, e.To, j.Priority)
			return nil
		})
	if err != nil {
		log.Fatal(err)
	}
	log.Print("worker stopped")
}
