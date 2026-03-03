package models

import "time"

// Log represents a log entry
type Log struct {
	Timestamp time.Time              `json:"timestamp"`
	Level     string                 `json:"level"`
	Service   string                 `json:"service"`
	Message   string                 `json:"message"`
	Metadata  map[string]interface{} `json:"metadata,omitempty"`
	TraceID   string                 `json:"trace_id,omitempty"`
	Host      string                 `json:"host,omitempty"`
	Type      string                 `json:"type,omitempty"`
}

// SearchRequest represents a search query request
type SearchRequest struct {
	StartTime string `json:"start_time,omitempty"`
	EndTime   string `json:"end_time,omitempty"`
	Level     string `json:"level,omitempty"`
	Service   string `json:"service,omitempty"`
	Message   string `json:"message,omitempty"`
	TraceID   string `json:"trace_id,omitempty"`
	Host      string `json:"host,omitempty"`
	Type      string `json:"type,omitempty"`
	Limit     int    `json:"limit"`
	Offset    int    `json:"offset"`
}

// SearchResponse represents the search results
type SearchResponse struct {
	Total int   `json:"total"`
	Logs  []Log `json:"logs"`
}

// HealthResponse represents the health check response
type HealthResponse struct {
	Status        string `json:"status"`
	KafkaStatus   string `json:"kafka_status"`
	ElasticStatus string `json:"elastic_status"`
}
