package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Anjali0777/flightpulse/internal/flight"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

func env(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}
func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func fail(w http.ResponseWriter, status int, message string) {
	reply(w, status, map[string]string{"error": message})
}

func main() {
	db, err := sql.Open("pgx", env("DATABASE_URL", "postgres://flightpulse:flightpulse@localhost:5432/flightpulse?sslmode=disable"))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(15)
	cache := redis.NewClient(&redis.Options{Addr: env("REDIS_ADDR", "localhost:6379"), ReadTimeout: time.Second, WriteTimeout: time.Second})
	defer cache.Close()
	writer := &kafka.Writer{Addr: kafka.TCP(strings.Split(env("KAFKA_BROKERS", "localhost:9092"), ",")...), Topic: env("KAFKA_TOPIC", "flight-events"), Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, WriteTimeout: 5 * time.Second, MaxAttempts: 3}
	defer writer.Close()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { reply(w, 200, map[string]string{"status": "alive"}) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if db.PingContext(ctx) != nil {
			fail(w, 503, "database unavailable")
			return
		}
		reply(w, 200, map[string]string{"status": "database ready"})
	})
	mux.HandleFunc("POST /events", func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 16*1024)
		defer r.Body.Close()
		var e flight.Event
		d := json.NewDecoder(r.Body)
		d.DisallowUnknownFields()
		if err := d.Decode(&e); err != nil {
			fail(w, 400, "invalid JSON")
			return
		}
		if d.Decode(new(any)) != io.EOF {
			fail(w, 400, "expected one JSON object")
			return
		}
		if err := e.Validate(); err != nil {
			fail(w, 400, err.Error())
			return
		}
		payload, err := json.Marshal(e)
		if err != nil {
			fail(w, 400, "invalid event")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
		defer cancel()
		if err := writer.WriteMessages(ctx, kafka.Message{Key: []byte(e.FlightID), Value: payload}); err != nil {
			log.Printf("publish: %v", err)
			fail(w, 503, "event broker unavailable; retry with same event_id")
			return
		}
		reply(w, http.StatusAccepted, map[string]string{"event_id": e.EventID, "status": "accepted"})
	})
	mux.HandleFunc("GET /flights/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if !flight.ValidID(id) {
			fail(w, 400, "invalid flight id")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		if data, err := cache.Get(ctx, "flight:"+id).Bytes(); err == nil && json.Valid(data) {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Data-Source", "redis")
			_, _ = w.Write(data)
			return
		}
		var data []byte
		err := db.QueryRowContext(ctx, `SELECT to_jsonb(f) FROM flights f WHERE flight_id=$1`, id).Scan(&data)
		if errors.Is(err, sql.ErrNoRows) {
			fail(w, 404, "flight not found")
			return
		}
		if err != nil {
			log.Printf("query: %v", err)
			fail(w, 503, "database unavailable")
			return
		}
		// Consumer owns cache writes; avoids a stale read overwriting a newer snapshot.
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Data-Source", "postgresql")
		_, _ = w.Write(data)
	})
	mux.HandleFunc("GET /alerts", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		var data []byte
		err := db.QueryRowContext(ctx, `SELECT COALESCE(jsonb_agg(a ORDER BY a.created_at DESC),'[]'::jsonb) FROM (SELECT * FROM alerts ORDER BY created_at DESC LIMIT 100) a`).Scan(&data)
		if err != nil {
			fail(w, 503, "database unavailable")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(data)
	})
	server := &http.Server{Addr: env("HTTP_ADDR", ":8080"), Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	log.Printf("FlightPulse API on %s", server.Addr)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
