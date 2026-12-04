// Command waypoint runs the HTTP API and a worker pool in one process.
//
//	POST /jobs      {"kind": "agent.demo", "payload": {...}, "max_attempts": 5}
//	GET  /jobs/{id} job status with its saved steps
//	PUT  /queues/{name} {"max_running": 2}  (0 removes the limit)
//	POST /jobs/{id}/signals/{name}  any JSON, e.g. {"approved": true}
//	GET  /jobs?status=dead&limit=50, GET /stats, POST /jobs/{id}/retry  (dashboard)
//	GET  /  landing page, GET /app  dashboard
//	GET  /metrics  Prometheus text format
//	PUT  /schedules/{name} {"cron": "*/5 * * * *", "job": {...}}  ("" cron deletes)
package main

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"waypoint/internal/db"
	"waypoint/internal/queue"
	"waypoint/internal/worker"
)

//go:embed web
var web embed.FS

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := db.Open(ctx, env("DATABASE_URL", "postgres://waypoint:waypoint@localhost:5432/waypoint"))
	if err != nil {
		log.Error("database", "err", err)
		os.Exit(1)
	}
	defer pool.Close()
	q := queue.New(pool)

	handlers := map[string]worker.Handler{"agent.demo": demoAgent(log)}
	if key := os.Getenv("ANTHROPIC_API_KEY"); key != "" {
		handlers["agent.research"] = researchAgent(newClaude(key))
	}
	workers := &worker.Pool{
		Q: q, Queue: "default", Concurrency: 4,
		Lease: 15 * time.Second, Poll: 500 * time.Millisecond,
		Handlers: handlers,
		Log:      log,
	}
	done := make(chan struct{})
	go func() { workers.Run(ctx); close(done) }()

	srv := &http.Server{Addr: env("ADDR", ":8080"), Handler: routes(q, &workers.Metrics)}
	go func() {
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			log.Error("http", "err", err)
			stop()
		}
	}()
	log.Info("waypoint running", "addr", srv.Addr)

	<-ctx.Done()
	log.Info("shutting down, finishing in-progress jobs")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	<-done
}

func routes(q *queue.Queue, m *worker.Metrics) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", metrics(q, m))
	mux.HandleFunc("POST /jobs", func(w http.ResponseWriter, r *http.Request) {
		var j queue.NewJob
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&j); err != nil {
			http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
			return
		}
		if j.Kind == "" {
			http.Error(w, "kind is required", http.StatusBadRequest)
			return
		}
		id, err := q.Enqueue(r.Context(), j)
		if err != nil {
			http.Error(w, "could not enqueue", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusCreated)
		writeJSON(w, map[string]int64{"id": id})
	})
	mux.HandleFunc("GET /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
		if err != nil {
			http.Error(w, "invalid id", http.StatusBadRequest)
			return
		}
		s, err := q.Get(r.Context(), id)
		if err != nil {
			http.Error(w, "could not load job", http.StatusInternalServerError)
			return
		}
		if s == nil {
			http.NotFound(w, r)
			return
		}
		writeJSON(w, s)
	})
	mux.HandleFunc("PUT /queues/{name}", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			MaxRunning int `json:"max_running"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<10)).Decode(&body); err != nil {
			http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
			return
		}
		if err := q.SetLimit(r.Context(), r.PathValue("name"), body.MaxRunning); err != nil {
			http.Error(w, "could not set limit", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /jobs/{id}/signals/{name}", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
		if err != nil {
			http.Error(w, "invalid id", http.StatusBadRequest)
			return
		}
		var payload json.RawMessage
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&payload); err != nil {
			http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
			return
		}
		found, err := q.Signal(r.Context(), id, r.PathValue("name"), payload)
		if err != nil {
			http.Error(w, "could not signal", http.StatusInternalServerError)
			return
		}
		if !found {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("PUT /schedules/{name}", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Cron string       `json:"cron"`
			Job  queue.NewJob `json:"job"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
			http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
			return
		}
		if body.Cron != "" {
			if _, err := queue.ParseCron(body.Cron); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if body.Job.Kind == "" {
				http.Error(w, "job.kind is required", http.StatusBadRequest)
				return
			}
		}
		if err := q.SetSchedule(r.Context(), r.PathValue("name"), body.Cron, body.Job); err != nil {
			http.Error(w, "could not set schedule", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /jobs", func(w http.ResponseWriter, r *http.Request) {
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if limit < 1 || limit > 200 {
			limit = 50
		}
		l, err := q.List(r.Context(), r.URL.Query().Get("status"), limit)
		if err != nil {
			http.Error(w, "could not list jobs", http.StatusInternalServerError)
			return
		}
		writeJSON(w, l)
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		s, err := q.Stats(r.Context())
		if err != nil {
			http.Error(w, "could not load stats", http.StatusInternalServerError)
			return
		}
		writeJSON(w, s)
	})
	mux.HandleFunc("POST /jobs/{id}/retry", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
		if err != nil {
			http.Error(w, "invalid id", http.StatusBadRequest)
			return
		}
		ok, err := q.Retry(r.Context(), id)
		if err != nil {
			http.Error(w, "could not retry", http.StatusInternalServerError)
			return
		}
		if !ok {
			http.Error(w, "no such dead job", http.StatusConflict)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	site, _ := fs.Sub(web, "web")
	page := func(name string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) { http.ServeFileFS(w, r, site, name) }
	}
	mux.HandleFunc("GET /{$}", page("index.html"))
	mux.HandleFunc("GET /app", page("app.html"))
	mux.Handle("GET /static/", http.StripPrefix("/static/", http.FileServerFS(site)))
	return mux
}

// demoAgent stands in for a real agent: five steps that each take a second
// and fail at random, like a flaky LLM API. On retry, finished steps are
// replayed from the database rather than run again. Optionally it first fans
// out fan_out sub-agents and waits for them, and with approval it pauses after
// step 2 until POST /jobs/{id}/signals/approve.
func demoAgent(log *slog.Logger) worker.Handler {
	return func(ctx context.Context, q *queue.Queue, j *queue.Job) error {
		var p struct {
			FailRate float64 `json:"fail_rate"`
			FanOut   int     `json:"fan_out"`
			Approval bool    `json:"approval"`
		}
		_ = json.Unmarshal(j.Payload, &p)

		if p.FanOut > 0 {
			subtasks := make([]queue.NewJob, p.FanOut)
			for i := range subtasks {
				subtasks[i] = queue.NewJob{Kind: "agent.demo", MaxAttempts: 10,
					Payload: json.RawMessage(fmt.Sprintf(`{"fail_rate":%g}`, p.FailRate))}
			}
			done, err := q.FanOut(ctx, j, "subtasks", subtasks)
			if err != nil {
				return err
			}
			log.Info("all sub-agents finished", "job", j.ID, "count", len(done))
		}

		for i := 1; i <= 5; i++ {
			name := fmt.Sprintf("step-%d", i)
			ran := false
			_, err := q.Step(ctx, j, name, func(ctx context.Context) (any, error) {
				ran = true
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(time.Second):
				}
				if rand.Float64() < p.FailRate {
					return nil, fmt.Errorf("%s: simulated 429 from LLM provider", name)
				}
				return map[string]any{"step": i, "tokens": 400 + rand.IntN(800)}, nil
			})
			if err != nil {
				return err
			}
			if ran {
				log.Info("step ran", "job", j.ID, "step", name)
			} else {
				log.Info("step replayed from checkpoint", "job", j.ID, "step", name)
			}
			if i == 2 && p.Approval {
				decision, err := q.WaitSignal(ctx, j, "approve")
				if err != nil {
					return err
				}
				var d struct {
					Approved bool `json:"approved"`
				}
				_ = json.Unmarshal(decision, &d)
				if !d.Approved {
					log.Info("rejected by a human, stopping", "job", j.ID)
					return nil
				}
			}
		}
		return nil
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
