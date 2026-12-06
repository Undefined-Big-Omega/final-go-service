package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"example.com/go-stream-analytics/internal/service"
	"github.com/redis/go-redis/v9"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("service stopped", "error", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	stopContext, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	workerContext, stopWorkers := context.WithCancel(context.Background())
	defer stopWorkers()

	redisAddress := environment("REDIS_ADDRESS", "127.0.0.1:6379")
	client := redis.NewClient(&redis.Options{
		Addr: redisAddress, Password: os.Getenv("REDIS_PASSWORD"),
		PoolSize: 24, MaxRetries: -1, ContextTimeoutEnabled: true,
		ReadTimeout: time.Second, WriteTimeout: time.Second,
	})
	defer client.Close()

	address := environment("HTTP_ADDRESS", ":8080")
	workers := positiveInteger("ANALYTICS_WORKERS", 4)
	queueSize := positiveInteger("ANALYTICS_QUEUE_SIZE", 256)
	server := &http.Server{
		Addr: address, Handler: service.New(workerContext, client, workers, queueSize, log),
		ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second,
	}
	if profileAddress := os.Getenv("PROFILE_ADDRESS"); profileAddress != "" {
		defer profiling(profileAddress, log).Close()
	}

	serverError := make(chan error, 1)
	go func() {
		log.Info("HTTP server listening", "address", address, "redis", redisAddress, "workers", workers)
		serverError <- server.ListenAndServe()
	}()
	select {
	case err := <-serverError:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-stopContext.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		return server.Shutdown(shutdown)
	}
	return nil
}

func profiling(address string, log *slog.Logger) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	server := &http.Server{Addr: address, Handler: mux, ReadHeaderTimeout: 3 * time.Second}
	go func() {
		if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			log.Error("pprof listen failed", "error", err)
		}
	}()
	return server
}

func environment(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func positiveInteger(key string, fallback int) int {
	value, err := strconv.Atoi(os.Getenv(key))
	if err == nil && value > 0 {
		return value
	}
	return fallback
}
