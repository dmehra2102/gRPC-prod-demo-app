package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	pb "github.com/dmehra2102/gRPC-prod-demo-app/proto"
)

var (
	clientRequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "grpc_client_requests_total",
			Help: "Total number of gRPC client response",
		},
		[]string{"method", "status", "backend"},
	)

	clientRequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name: "grpc_cleint_request_duration_seconds",
			Help: "gRPC client request duration in seconds",
		},
		[]string{"method"},
	)
)

func main() {
	serverAddr := getEnv("GRPC_SERVER", "dns:///grpc-server:50051")
	metricsPort := getEnv("METRICS_PORT", "9091")
	requestInterval := getEnv("REQUEST_INTERVAL", "1s")

	interval, err := time.ParseDuration(requestInterval)
	if err != nil {
		log.Fatalf("Invalid request interval: %v", err)
	}

	// Start metrics server
	go startMetricsServer(metricsPort)

	// Important: Seting up gRPC connection with client-side load balancing

	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),

		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                10 * time.Second,
			Timeout:             3 * time.Second,
			PermitWithoutStream: true,
		}),

		grpc.WithDefaultServiceConfig(`{
		"loadBalancingConfig": [
			{ "round_robin": {} }
		]
	}`),
	}

	log.Printf("Connecting to gRPC server: %s", serverAddr)

	// grpc.NewClient is the modern replacement for grpc.Dial / DialContext
	conn, err := grpc.NewClient(serverAddr, opts...)
	if err != nil {
		log.Fatalf("failed to create gRPC client: %v", err)
	}
	defer conn.Close()

	client := pb.NewGreeterServiceClient(conn)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	requestCounter := 0
	log.Println("Client started, sending requests...")

	for {
		select {
		case <-ticker.C:
			requestCounter++
			go makeRequest(client, requestCounter)

			// Every 10 requests, make a streaming request
			if requestCounter%10 == 0 {
				go makeStreamingRequest(client, requestCounter)
			}

		case <-quit:
			log.Println("Shutting down client...")
			return
		}
	}
}

func makeRequest(client pb.GreeterServiceClient, counter int) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req := &pb.HelloRequest{
		Name: fmt.Sprintf("Client-Request-%d", counter),
	}

	resp, err := client.SayHello(ctx, req)
	duration := time.Since(start).Seconds()

	if err != nil {
		log.Printf("Request %d failed: %v", counter, err)
		clientRequestsTotal.WithLabelValues("SayHello", "error", "unknown").Inc()
		clientRequestDuration.WithLabelValues("SayHello").Observe(duration)
		return
	}

	log.Printf("Request %d: %s (duration: %.3fs)", counter, resp.Message, duration)
	clientRequestsTotal.WithLabelValues("SayHello", "success", resp.Hostname).Inc()
	clientRequestDuration.WithLabelValues("SayHello").Observe(duration)
}

func makeStreamingRequest(client pb.GreeterServiceClient, counter int) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	req := &pb.HelloRequest{
		Name: fmt.Sprintf("Stream-Request-%d", counter),
	}

	stream, err := client.StreamHello(ctx, req)
	if err != nil {
		log.Printf("Stream %d failed to start: %v", counter, err)
		clientRequestsTotal.WithLabelValues("StreamHello", "error", "unknown").Inc()
		return
	}

	var lastHostname string
	messageCount := 0

	for {
		resp, err := stream.Recv()
		if err != nil {
			break
		}
		lastHostname = resp.Hostname
		messageCount++
		log.Printf("Stream %d message %d: %s", counter, messageCount, resp.Message)
	}

	duration := time.Since(start).Seconds()
	clientRequestsTotal.WithLabelValues("StreamHello", "success", lastHostname).Inc()
	clientRequestDuration.WithLabelValues("StreamHello").Observe(duration)
}

func startMetricsServer(port string) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})

	server := &http.Server{
		Addr:         ":" + port,
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	log.Printf("Metrics server starting on port %s", port)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("Metrics server failed: %v", err)
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
