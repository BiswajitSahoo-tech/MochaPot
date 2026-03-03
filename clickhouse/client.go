package clickhouse

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/sipun/mochapot/models"
)

// Client wraps the ClickHouse connection.
type Client struct {
	conn driver.Conn
}

// NewClient connects to ClickHouse using the given DSN.
// DSN format: clickhouse://host:9000/database
func NewClient(dsn string) (*Client, error) {
	opts, err := clickhouse.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("invalid clickhouse DSN: %w", err)
	}
	opts.MaxOpenConns = 20
	opts.MaxIdleConns = 10
	opts.ConnMaxLifetime = 10 * time.Minute

	conn, err := clickhouse.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("error opening clickhouse connection: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := conn.Ping(ctx); err != nil {
		return nil, fmt.Errorf("clickhouse ping failed: %w", err)
	}

	log.Println("ClickHouse connection established")
	return &Client{conn: conn}, nil
}

// BulkIndex inserts a batch of logs using ClickHouse native batch insert.
func (c *Client) BulkIndex(ctx context.Context, logs []models.Log) error {
	if len(logs) == 0 {
		return nil
	}

	batch, err := c.conn.PrepareBatch(ctx, "INSERT INTO code_logs (timestamp, level, service, message, metadata, trace_id, host, type)")
	if err != nil {
		return fmt.Errorf("error preparing batch: %w", err)
	}

	for _, l := range logs {
		// Convert metadata: values are already strings from protobuf
		md := make(map[string]string, len(l.Metadata))
		for k, v := range l.Metadata {
			if s, ok := v.(string); ok {
				md[k] = s
			}
		}
		if err := batch.Append(
			l.Timestamp,
			l.Level,
			l.Service,
			l.Message,
			md,
			l.TraceID,
			l.Host,
			l.Type,
		); err != nil {
			return fmt.Errorf("error appending row: %w", err)
		}
	}

	return batch.Send()
}

// Search queries logs from ClickHouse based on the search request.
func (c *Client) Search(ctx context.Context, req models.SearchRequest) (*models.SearchResponse, error) {
	var conditions []string
	var args []interface{}

	if req.Level != "" {
		conditions = append(conditions, "level = ?")
		args = append(args, req.Level)
	}
	if req.Service != "" {
		conditions = append(conditions, "service = ?")
		args = append(args, req.Service)
	}
	if req.TraceID != "" {
		conditions = append(conditions, "trace_id = ?")
		args = append(args, req.TraceID)
	}
	if req.Host != "" {
		conditions = append(conditions, "host = ?")
		args = append(args, req.Host)
	}
	if req.Type != "" {
		conditions = append(conditions, "type = ?")
		args = append(args, req.Type)
	}
	if req.Message != "" {
		conditions = append(conditions, "message ILIKE ?")
		args = append(args, "%"+req.Message+"%")
	}
	if req.StartTime != "" {
		conditions = append(conditions, "timestamp >= ?")
		args = append(args, req.StartTime)
	}
	if req.EndTime != "" {
		conditions = append(conditions, "timestamp <= ?")
		args = append(args, req.EndTime)
	}

	where := ""
	if len(conditions) > 0 {
		where = "WHERE " + strings.Join(conditions, " AND ")
	}

	// Get total count
	countQuery := fmt.Sprintf("SELECT count() FROM code_logs %s", where)
	var total uint64
	if err := c.conn.QueryRow(ctx, countQuery, args...).Scan(&total); err != nil {
		return nil, fmt.Errorf("count query failed: %w", err)
	}

	// Get rows
	limit := req.Limit
	if limit <= 0 {
		limit = 100
	}
	offset := req.Offset
	if offset < 0 {
		offset = 0
	}

	dataQuery := fmt.Sprintf(
		"SELECT timestamp, level, service, message, metadata, trace_id, host, type FROM code_logs %s ORDER BY timestamp DESC LIMIT %d OFFSET %d",
		where, limit, offset,
	)

	rows, err := c.conn.Query(ctx, dataQuery, args...)
	if err != nil {
		return nil, fmt.Errorf("data query failed: %w", err)
	}
	defer rows.Close()

	var logs []models.Log
	for rows.Next() {
		var (
			ts      time.Time
			level   string
			service string
			message string
			md      map[string]string
			traceID string
			host    string
			logType string
		)
		if err := rows.Scan(&ts, &level, &service, &message, &md, &traceID, &host, &logType); err != nil {
			return nil, fmt.Errorf("scan error: %w", err)
		}
		// Convert map[string]string to map[string]interface{}
		metadata := make(map[string]interface{}, len(md))
		for k, v := range md {
			metadata[k] = v
		}
		logs = append(logs, models.Log{
			Timestamp: ts,
			Level:     level,
			Service:   service,
			Message:   message,
			Metadata:  metadata,
			TraceID:   traceID,
			Host:      host,
			Type:      logType,
		})
	}

	return &models.SearchResponse{
		Total: int(total),
		Logs:  logs,
	}, nil
}

// Ping checks if ClickHouse is reachable.
func (c *Client) Ping(ctx context.Context) error {
	return c.conn.Ping(ctx)
}
