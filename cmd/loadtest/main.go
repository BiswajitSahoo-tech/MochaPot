package main

import (
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/IBM/sarama"
	"github.com/sipun/mochapot/proto/logpb"
	"google.golang.org/protobuf/proto"
)

// ══════════════════════════════════════════════════════════════════════
// Configuration
// ══════════════════════════════════════════════════════════════════════

var (
	kafkaBrokers = getEnv("KAFKA_BROKERS", "kafka:9092")
	kafkaTopic   = getEnv("KAFKA_TOPIC", "code_logs")
	apiURL       = getEnv("API_URL", "http://log-service:8080")
	chURL        = getEnv("CH_URL", "http://clickhouse:8123")
	totalLogs    = getEnvInt("TOTAL_LOGS", 50000)
	numWorkers   = getEnvInt("NUM_WORKERS", 20)
	poolSize     = getEnvInt("POOL_SIZE", 10000) // pre-serialized payload pool
)

// ══════════════════════════════════════════════════════════════════════
// Realistic log data pools
// ══════════════════════════════════════════════════════════════════════

var levels = []string{"INFO", "WARN", "ERROR", "DEBUG", "FATAL"}
var levelWeights = []int{50, 20, 15, 10, 5}

var services = []string{
	"auth-service", "payment-service", "api-gateway", "user-service",
	"notification-service", "order-service", "inventory-service",
	"search-service", "analytics-service", "monitoring-service",
}

var hosts = []string{
	"prod-web-01", "prod-web-02", "prod-web-03", "prod-web-04",
	"prod-api-01", "prod-api-02", "prod-api-03",
	"prod-worker-01", "prod-worker-02", "prod-worker-03",
}

var logTypes = []string{"APP", "AUDIT", "ACCESS"}

var messageTemplates = map[string][]string{
	"INFO": {
		"Request processed successfully in %dms",
		"User %s authenticated via OAuth2",
		"Cache hit for key session:%s",
		"Database connection pool: %d active, %d idle",
		"Health check passed for downstream service %s",
		"Scheduled job %s completed successfully",
		"Message published to queue %s",
		"API rate limit check passed for client %s",
		"SSL certificate valid for %d more days",
		"Configuration reloaded from remote source",
	},
	"WARN": {
		"High memory usage detected: %d%% utilized",
		"Slow query detected: %dms for table %s",
		"Connection pool nearing capacity: %d/%d",
		"Retry attempt %d/%d for downstream call to %s",
		"Request rate approaching limit: %d/min",
		"Deprecation warning: endpoint /api/v1/%s will be removed",
		"Disk usage at %d%% on volume /data",
		"Response time SLA breach: %dms exceeds %dms threshold",
		"Certificate expiring in %d days",
		"Kafka consumer lag detected: %d messages behind",
	},
	"ERROR": {
		"Payment processing failed: insufficient funds for txn %s",
		"Database connection timeout after %dms",
		"Failed to send notification to user %s: SMTP error",
		"Elasticsearch bulk index failed: %d documents rejected",
		"Authentication failed: invalid token for session %s",
		"Circuit breaker OPEN for service %s after %d failures",
		"Out of memory: heap allocation failed at %dMB",
		"TLS handshake failed with upstream %s",
		"Request validation failed: missing required field %s",
		"Deadlock detected in transaction %s",
	},
	"DEBUG": {
		"Incoming request: %s %s from %s",
		"SQL query: SELECT * FROM %s WHERE id = %s",
		"Cache miss for key: user:%s:preferences",
		"Goroutine count: %d, heap size: %dMB",
		"HTTP response headers: Content-Type=%s, X-Request-ID=%s",
		"Marshaled payload size: %d bytes",
		"Connection established to %s:%d",
		"Worker pool status: %d busy, %d idle",
		"Feature flag %s evaluated to %s for user %s",
		"Span context: trace=%s, span=%s, sampled=true",
	},
	"FATAL": {
		"CRITICAL: Primary database cluster unreachable",
		"CRITICAL: Kafka broker connection lost, no brokers available",
		"CRITICAL: Out of disk space on /var/log",
		"CRITICAL: Unrecoverable state corruption detected in shard %d",
		"CRITICAL: License key expired, service shutting down",
	},
}

var endpoints = []string{"/api/users", "/api/orders", "/api/payments", "/api/search", "/api/inventory", "/api/notifications", "/api/analytics", "/api/health", "/api/config", "/api/webhooks"}
var methods = []string{"GET", "POST", "PUT", "DELETE", "PATCH"}
var statusCodes = []int{200, 201, 204, 301, 400, 401, 403, 404, 500, 502, 503}
var regions = []string{"us-east-1", "us-west-2", "eu-west-1", "ap-south-1"}

// ══════════════════════════════════════════════════════════════════════
// Log generator (produces protobuf LogEntry)
// ══════════════════════════════════════════════════════════════════════

func weightedLevel(r *rand.Rand) string {
	n := r.Intn(100)
	switch {
	case n < 50:
		return "INFO"
	case n < 70:
		return "WARN"
	case n < 85:
		return "ERROR"
	case n < 95:
		return "DEBUG"
	default:
		return "FATAL"
	}
}

func generateTraceID(r *rand.Rand) string {
	return fmt.Sprintf("%08x%08x%08x%08x", r.Uint32(), r.Uint32(), r.Uint32(), r.Uint32())
}

func generateLog(r *rand.Rand) *logpb.LogEntry {
	level := weightedLevel(r)
	service := services[r.Intn(len(services))]
	host := hosts[r.Intn(len(hosts))]
	traceID := generateTraceID(r)

	templates := messageTemplates[level]
	msgTemplate := templates[r.Intn(len(templates))]

	message := fmt.Sprintf(msgTemplate, r.Intn(1000), r.Intn(1000))
	logType := logTypes[r.Intn(len(logTypes))]

	return &logpb.LogEntry{
		TimestampUnixNs: time.Now().UnixNano(),
		Level:           level,
		Service:         service,
		Message:         message,
		Metadata: map[string]string{
			"region":     regions[r.Intn(len(regions))],
			"endpoint":   endpoints[r.Intn(len(endpoints))],
			"method":     methods[r.Intn(len(methods))],
			"status":     strconv.Itoa(statusCodes[r.Intn(len(statusCodes))]),
			"worker_id":  strconv.Itoa(r.Intn(numWorkers)),
			"request_id": generateTraceID(r),
		},
		TraceId: traceID,
		Host:    host,
		Type:    logType,
	}
}

// ══════════════════════════════════════════════════════════════════════
// Pre-serialized payload pool (protobuf)
// ══════════════════════════════════════════════════════════════════════

func buildPayloadPool(size int) [][]byte {
	fmt.Printf("⚙ Pre-generating %d log payloads (protobuf)...\n", size)
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	pool := make([][]byte, size)
	for i := 0; i < size; i++ {
		entry := generateLog(r)
		data, _ := proto.Marshal(entry)
		pool[i] = data
	}
	fmt.Printf("✓ Payload pool ready (avg size: %d bytes, format: protobuf)\n", len(pool[0]))
	return pool
}

// ══════════════════════════════════════════════════════════════════════
// Main
// ══════════════════════════════════════════════════════════════════════

func main() {
	runtime.GOMAXPROCS(runtime.NumCPU())

	fmt.Println("╔═══════════════════════════════════════════════════════════╗")
	fmt.Println("║          MochaPot Load Test — Production Scale           ║")
	fmt.Println("╚═══════════════════════════════════════════════════════════╝")
	fmt.Println()
	fmt.Printf("  Target:     %s (topic: %s)\n", kafkaBrokers, kafkaTopic)
	fmt.Printf("  Total Logs: %d\n", totalLogs)
	fmt.Printf("  Workers:    %d\n", numWorkers)
	fmt.Printf("  Pool Size:  %d\n", poolSize)
	fmt.Printf("  API URL:    %s\n", apiURL)
	fmt.Printf("  CPUs:       %d\n", runtime.NumCPU())
	fmt.Println()

	// ── Pre-generate payload pool ────────────────────────────────────
	payloadPool := buildPayloadPool(poolSize)

	// ── Create Kafka async producer ──────────────────────────────────
	config := sarama.NewConfig()
	config.Version = sarama.V3_6_0_0
	config.Producer.Return.Successes = true
	config.Producer.Return.Errors = true
	config.Producer.Compression = sarama.CompressionSnappy
	// Aggressive batching for maximum throughput
	config.Producer.Flush.Frequency = 50 * time.Millisecond
	config.Producer.Flush.Messages = 2000
	config.Producer.Flush.Bytes = 1024 * 1024 // 1MB flush
	config.Producer.MaxMessageBytes = 1048576
	config.Producer.RequiredAcks = sarama.NoResponse // fire-and-forget for max speed
	config.Net.MaxOpenRequests = 20
	config.ChannelBufferSize = 8192

	producer, err := sarama.NewAsyncProducer([]string{kafkaBrokers}, config)
	if err != nil {
		fmt.Printf("✗ Failed to create Kafka producer: %v\n", err)
		os.Exit(1)
	}
	defer producer.Close()
	fmt.Println("✓ Kafka async producer connected")

	// ── Track metrics ────────────────────────────────────────────────
	var produced int64
	var sent int64
	var totalBytes int64
	var errors int64

	// Drain successes and errors with multiple goroutines
	var wgDrain sync.WaitGroup
	wgDrain.Add(2)

	go func() {
		defer wgDrain.Done()
		for range producer.Successes() {
			atomic.AddInt64(&produced, 1)
		}
	}()

	go func() {
		defer wgDrain.Done()
		for err := range producer.Errors() {
			atomic.AddInt64(&errors, 1)
			_ = err
		}
	}()

	// ── Progress reporter ────────────────────────────────────────────
	startTime := time.Now()
	done := make(chan struct{})

	go func() {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				s := atomic.LoadInt64(&sent)
				p := atomic.LoadInt64(&produced)
				e := atomic.LoadInt64(&errors)
				elapsed := time.Since(startTime).Seconds()
				sendRate := float64(s) / elapsed
				ackRate := float64(p) / elapsed
				bytesSent := atomic.LoadInt64(&totalBytes)
				mbSent := float64(bytesSent) / (1024 * 1024)
				mbRate := mbSent / elapsed
				pct := float64(s) * 100.0 / float64(totalLogs)

				fmt.Printf("  ⏳ Sent: %d | Acked: %d (%.1f%%) | %.0f sent/sec | %.0f acked/sec | %.2f MB/sec | errors: %d\n",
					s, p, pct, sendRate, ackRate, mbRate, e)
			}
		}
	}()

	// ── Produce logs with concurrent workers ─────────────────────────
	fmt.Printf("\n🚀 Starting production of %d logs...\n\n", totalLogs)

	var wgWorkers sync.WaitGroup
	logsPerWorker := totalLogs / numWorkers
	remainder := totalLogs % numWorkers
	poolLen := len(payloadPool)

	for w := 0; w < numWorkers; w++ {
		count := logsPerWorker
		if w < remainder {
			count++
		}

		wgWorkers.Add(1)
		go func(workerID, count int) {
			defer wgWorkers.Done()
			r := rand.New(rand.NewSource(time.Now().UnixNano() + int64(workerID)))

			for i := 0; i < count; i++ {
				// Pick a random pre-serialized payload from the pool
				data := payloadPool[r.Intn(poolLen)]
				atomic.AddInt64(&totalBytes, int64(len(data)))
				atomic.AddInt64(&sent, 1)

				// Deserialize to get the Level for the key
				var pb logpb.LogEntry
				if err := proto.Unmarshal(data, &pb); err != nil {
					// Handle error, maybe skip this message or log it
					atomic.AddInt64(&errors, 1)
					continue
				}

				msg := &sarama.ProducerMessage{
					Topic: kafkaTopic,
					Key:   sarama.StringEncoder(pb.Level), // Semantic Partitioning: Partition by level
					Value: sarama.ByteEncoder(data),
				}
				producer.Input() <- msg
			}
		}(w, count)
	}

	// Wait for all workers to finish sending
	wgWorkers.Wait()
	sendDuration := time.Since(startTime)

	// Close the producer to flush remaining messages, then drain
	producer.AsyncClose()
	wgDrain.Wait()
	close(done)

	// ── Production summary ───────────────────────────────────────────
	elapsed := time.Since(startTime)
	finalSent := atomic.LoadInt64(&sent)
	finalProduced := atomic.LoadInt64(&produced)
	finalErrors := atomic.LoadInt64(&errors)
	finalBytes := atomic.LoadInt64(&totalBytes)
	mbTotal := float64(finalBytes) / (1024 * 1024)

	fmt.Println()
	fmt.Println("╔═══════════════════════════════════════════════════════════╗")
	fmt.Println("║               Production Phase Complete                  ║")
	fmt.Println("╠═══════════════════════════════════════════════════════════╣")
	fmt.Printf("║  Logs sent:        %-38d ║\n", finalSent)
	fmt.Printf("║  Logs acked:       %-38d ║\n", finalProduced)
	fmt.Printf("║  Errors:           %-38d ║\n", finalErrors)
	fmt.Printf("║  Send duration:    %-38s ║\n", sendDuration.Round(time.Millisecond))
	fmt.Printf("║  Total duration:   %-38s ║\n", elapsed.Round(time.Millisecond))
	fmt.Printf("║  Send rate:        %-38s ║\n",
		fmt.Sprintf("%.0f logs/sec", float64(finalSent)/sendDuration.Seconds()))
	fmt.Printf("║  Ack rate:         %-38s ║\n",
		fmt.Sprintf("%.0f logs/sec", float64(finalProduced)/elapsed.Seconds()))
	fmt.Printf("║  Data sent:        %-38s ║\n",
		fmt.Sprintf("%.2f MB (%.2f MB/sec)", mbTotal, mbTotal/elapsed.Seconds()))
	fmt.Printf("║  Avg log size:     %-38s ║\n",
		fmt.Sprintf("%d bytes", finalBytes/maxInt(finalSent, 1)))
	fmt.Println("╚═══════════════════════════════════════════════════════════╝")

	// ── Wait for processing ──────────────────────────────────────────
	processingWait := 30 * time.Second
	if totalLogs >= 500000 {
		processingWait = 90 * time.Second
	}
	fmt.Printf("\n⏳ Waiting up to %s for log-service to consume and index...\n", processingWait)

	// Poll ES count until all indexed or timeout
	pollStart := time.Now()
	pollInterval := 5 * time.Second
	var lastCount int
	for time.Since(pollStart) < processingWait {
		time.Sleep(pollInterval)
		// Trigger ES refresh to make indexed docs searchable
		refreshES()
		count := getESCount()
		if count >= 0 {
			elapsed := time.Since(pollStart).Round(time.Second)
			fmt.Printf("  📊 t+%v: ES count: %d / %d (%.1f%%)\n",
				elapsed, count, finalProduced, float64(count)*100/float64(finalProduced))
			lastCount = count
			if int64(count) >= finalProduced {
				fmt.Println("  ✅ All logs indexed!")
				break
			}
		}
	}
	_ = lastCount

	// ── Verification via API ─────────────────────────────────────────
	fmt.Println()
	fmt.Println("╔═══════════════════════════════════════════════════════════╗")
	fmt.Println("║                Verification Results                      ║")
	fmt.Println("╠═══════════════════════════════════════════════════════════╣")

	esCount := getESCount()
	if esCount >= 0 {
		successRate := float64(esCount) * 100.0 / float64(finalProduced)
		fmt.Printf("║  Logs produced:      %-36d ║\n", finalProduced)
		fmt.Printf("║  Logs in ES:         %-36d ║\n", esCount)
		fmt.Printf("║  Ingestion rate:     %-36s ║\n", fmt.Sprintf("%.2f%%", successRate))
	} else {
		fmt.Println("║  ⚠ Could not query Elasticsearch count                  ║")
	}

	for _, level := range []string{"INFO", "ERROR", "WARN", "DEBUG", "FATAL"} {
		count := queryAPIByLevel(level)
		if count >= 0 {
			fmt.Printf("║  %-20s %-36d ║\n", fmt.Sprintf("  %s logs:", level), count)
		}
	}

	fmt.Println("╚═══════════════════════════════════════════════════════════╝")
	fmt.Println()

	if esCount >= 0 && float64(esCount)/float64(finalProduced) >= 0.95 {
		fmt.Println("✅ LOAD TEST PASSED — Service handled production-scale ingestion!")
	} else if esCount >= 0 {
		fmt.Println("⚠️  LOAD TEST WARNING — Some logs may still be processing or were dropped.")
	} else {
		fmt.Println("❌ LOAD TEST FAILED — Could not verify ingestion.")
	}
	fmt.Println()
}

// ══════════════════════════════════════════════════════════════════════
// Helpers
// ══════════════════════════════════════════════════════════════════════

func refreshES() {
	// ClickHouse doesn't need explicit refresh — no-op
}

func queryCH(query string) int {
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(fmt.Sprintf("%s/?query=%s", chURL, query))
	if err != nil {
		return -1
	}
	defer resp.Body.Close()

	var buf [32]byte
	n, _ := resp.Body.Read(buf[:])
	val, err := strconv.Atoi(strings.TrimSpace(string(buf[:n])))
	if err != nil {
		return -1
	}
	return val
}

func getESCount() int {
	return queryCH("SELECT+count()+FROM+code_logs")
}

func queryAPIByLevel(level string) int {
	return queryCH(fmt.Sprintf("SELECT+count()+FROM+code_logs+WHERE+level='%s'", level))
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func maxInt(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
