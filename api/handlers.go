package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/gorilla/mux"
	"github.com/sipun/mochapot/consumer"
	"github.com/sipun/mochapot/models"
	"github.com/sipun/mochapot/storage"
)

// Handler holds dependencies for API handlers
type Handler struct {
	store        storage.Storage
	kafkaBrokers []string
}

// NewHandler creates a new API handler
func NewHandler(store storage.Storage, kafkaBrokers []string) *Handler {
	return &Handler{
		store:        store,
		kafkaBrokers: kafkaBrokers,
	}
}

// SearchLogs handles log search requests
func (h *Handler) SearchLogs(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// Parse query parameters
	query := r.URL.Query()
	
	limit, _ := strconv.Atoi(query.Get("limit"))
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}

	offset, _ := strconv.Atoi(query.Get("offset"))
	if offset < 0 {
		offset = 0
	}

	searchReq := models.SearchRequest{
		StartTime: query.Get("start_time"),
		EndTime:   query.Get("end_time"),
		Level:     query.Get("level"),
		Host:      r.URL.Query().Get("host"),
		Type:      r.URL.Query().Get("type"),
		Message:   query.Get("message"),
		TraceID:   query.Get("trace_id"),
		Limit:     limit,
		Offset:    offset,
	}

	// Execute search
	result, err := h.store.Search(ctx, searchReq)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// Return results
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}

// HealthCheck handles health check requests
func (h *Handler) HealthCheck(w http.ResponseWriter, r *http.Request) {
	ctx := context.Background()

	response := models.HealthResponse{
		Status:        "healthy",
		KafkaStatus:   "unknown",
		ElasticStatus: "unknown",
	}

	// Check storage backend
	if err := h.store.Ping(ctx); err != nil {
		response.ElasticStatus = "unhealthy"
		response.Status = "degraded"
	} else {
		response.ElasticStatus = "healthy"
	}

	// Check Kafka
	if err := consumer.Ping(h.kafkaBrokers); err != nil {
		response.KafkaStatus = "unhealthy"
		response.Status = "degraded"
	} else {
		response.KafkaStatus = "healthy"
	}

	w.Header().Set("Content-Type", "application/json")
	statusCode := http.StatusOK
	if response.Status != "healthy" {
		statusCode = http.StatusServiceUnavailable
	}
	w.WriteHeader(statusCode)
	json.NewEncoder(w).Encode(response)
}

// SetupRouter sets up the HTTP router with all routes
func SetupRouter(handler *Handler) *mux.Router {
	router := mux.NewRouter()

	// API routes
	api := router.PathPrefix("/api/v1").Subrouter()
	api.HandleFunc("/logs/search", handler.SearchLogs).Methods("GET")
	api.HandleFunc("/health", handler.HealthCheck).Methods("GET")

	// Add CORS middleware
	router.Use(corsMiddleware)
	router.Use(loggingMiddleware)

	return router
}

// corsMiddleware adds CORS headers
func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")

		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}

		next.ServeHTTP(w, r)
	})
}

// loggingMiddleware logs HTTP requests
func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r)
	})
}

