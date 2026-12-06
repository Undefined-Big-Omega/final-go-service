package service

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"time"

	"example.com/go-stream-analytics/internal/analytics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

type job struct {
	ctx   context.Context
	event analytics.Event
	done  chan outcome
}

type outcome struct {
	raw []byte
	err error
}

type Server struct {
	store     redisStore
	jobs      chan job
	log       *slog.Logger
	requests  *prometheus.CounterVec
	latency   *prometheus.HistogramVec
	processed prometheus.Counter
	anomalies prometheus.Counter
	cache     *prometheus.CounterVec
}

func New(ctx context.Context, client *redis.Client, workers, queueSize int, logger *slog.Logger) http.Handler {
	server := &Server{store: redisStore{client: client}, jobs: make(chan job, queueSize), log: logger}
	server.requests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "stream_http_requests_total", Help: "HTTP requests served.",
	}, []string{"method", "route", "status"})
	server.latency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "stream_http_request_duration_seconds", Help: "HTTP handler latency.",
		Buckets: []float64{0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2},
	}, []string{"method", "route"})
	server.processed = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "stream_events_processed_total", Help: "Events successfully processed.",
	})
	server.anomalies = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "stream_anomalies_total", Help: "Events flagged by CPU or RPS analytics.",
	})
	server.cache = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "stream_analysis_cache_total", Help: "Analysis cache reads by result.",
	}, []string{"result"})

	registry := prometheus.NewRegistry()
	registry.MustRegister(server.requests, server.latency, server.processed, server.anomalies,
		server.cache, collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	for i := 0; i < workers; i++ {
		go server.worker(ctx)
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /readyz", server.ready)
	mux.Handle("POST /metrics", server.measure("metrics", http.HandlerFunc(server.ingest)))
	mux.Handle("GET /analyze", server.measure("analyze", http.HandlerFunc(server.analyze)))
	return mux
}

func (s *Server) worker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case current := <-s.jobs:
			raw, err := s.process(current.ctx, current.event)
			current.done <- outcome{raw: raw, err: err}
		}
	}
}

func (s *Server) process(ctx context.Context, event analytics.Event) ([]byte, error) {
	source, err := s.store.append(ctx, event)
	if err != nil {
		return nil, err
	}
	result := analytics.Analyze(source)
	raw, err := json.Marshal(result)
	if err != nil {
		return nil, err
	}
	if err := s.store.publish(ctx, source, raw); err != nil {
		return nil, err
	}
	s.processed.Inc()
	if result.Anomaly {
		s.anomalies.Inc()
	}
	return raw, nil
}

func (s *Server) ready(w http.ResponseWriter, req *http.Request) {
	ctx, cancel := context.WithTimeout(req.Context(), 500*time.Millisecond)
	defer cancel()
	if err := s.store.client.Ping(ctx).Err(); err != nil {
		http.Error(w, "Redis unavailable", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) ingest(w http.ResponseWriter, req *http.Request) {
	var input struct {
		Timestamp time.Time `json:"timestamp"`
		CPU       *float64  `json:"cpu"`
		RPS       *float64  `json:"rps"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, req.Body, 4096))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "request body exceeds 4096 bytes", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "invalid JSON event", http.StatusBadRequest)
		return
	}
	if decoder.Decode(new(any)) != io.EOF || input.Timestamp.IsZero() ||
		input.CPU == nil || !finiteRange(*input.CPU, 100) ||
		input.RPS == nil || !finiteRange(*input.RPS, 1e9) {
		http.Error(w, "expected timestamp, cpu 0..100, rps 0..1000000000", http.StatusBadRequest)
		return
	}

	ctx, cancel := context.WithTimeout(req.Context(), 2*time.Second)
	defer cancel()
	current := job{
		ctx: ctx, event: analytics.Event{Timestamp: input.Timestamp.UTC(), CPU: *input.CPU, RPS: *input.RPS},
		done: make(chan outcome, 1),
	}
	select {
	case s.jobs <- current:
	default:
		http.Error(w, "analytics queue full", http.StatusServiceUnavailable)
		return
	}
	select {
	case <-ctx.Done():
		http.Error(w, "analytics deadline exceeded", http.StatusGatewayTimeout)
	case result := <-current.done:
		if result.err != nil {
			s.log.Warn("event processing failed", "error", result.err)
			http.Error(w, "analytics unavailable", http.StatusServiceUnavailable)
			return
		}
		writeJSON(w, result.raw)
	}
}

func (s *Server) analyze(w http.ResponseWriter, req *http.Request) {
	useCache := req.URL.Query().Get("cache") != "off"
	ctx, cancel := context.WithTimeout(req.Context(), 2*time.Second)
	defer cancel()
	raw, status, err := s.store.latest(ctx, useCache)
	s.cache.WithLabelValues(status).Inc()
	if errors.Is(err, errNoAnalysis) {
		http.Error(w, "no processed events", http.StatusNotFound)
		return
	}
	if err != nil {
		s.log.Warn("analysis read failed", "error", err)
		http.Error(w, "analytics unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("X-Analysis-Cache", status)
	writeJSON(w, raw)
}

func finiteRange(value, upper float64) bool {
	return !math.IsNaN(value) && value >= 0 && value <= upper
}

func writeJSON(w http.ResponseWriter, raw []byte) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(raw)
}

func (s *Server) measure(route string, handler http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		started := time.Now()
		recorder := &statusWriter{ResponseWriter: w, status: "200"}
		handler.ServeHTTP(recorder, req)
		s.latency.WithLabelValues(req.Method, route).Observe(time.Since(started).Seconds())
		s.requests.WithLabelValues(req.Method, route, recorder.status).Inc()
	})
}

type statusWriter struct {
	http.ResponseWriter
	status string
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = strconv.Itoa(code)
	w.ResponseWriter.WriteHeader(code)
}
