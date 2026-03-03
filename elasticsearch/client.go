package elasticsearch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esapi"
	"github.com/sipun/mochapot/models"
)

// Client wraps the Elasticsearch client
type Client struct {
	es       *elasticsearch.Client
	index    string
	shards   int
	replicas int
}

// NewClient creates a new Elasticsearch client
func NewClient(addresses []string, index string, shards, replicas int) (*Client, error) {
	cfg := elasticsearch.Config{
		Addresses: addresses,
	}

	es, err := elasticsearch.NewClient(cfg)
	if err != nil {
		return nil, fmt.Errorf("error creating Elasticsearch client: %w", err)
	}

	client := &Client{
		es:       es,
		index:    index,
		shards:   shards,
		replicas: replicas,
	}

	// Create index with mapping if it doesn't exist
	if err := client.createIndexIfNotExists(); err != nil {
		return nil, err
	}

	return client, nil
}

// createIndexIfNotExists creates the index with proper mapping if it doesn't exist
func (c *Client) createIndexIfNotExists() error {
	// Check if index exists
	res, err := c.es.Indices.Exists([]string{c.index})
	if err != nil {
		return fmt.Errorf("error checking if index exists: %w", err)
	}
	defer res.Body.Close()

	if res.StatusCode == 200 {
		log.Printf("Index %s already exists", c.index)
		return nil
	}

	// Create index with mapping and performance-tuned settings
	mapping := fmt.Sprintf(`{
		"settings": {
			"number_of_shards": %d,
			"number_of_replicas": %d,
			"refresh_interval": "5s",
			"translog": {
				"durability": "async",
				"sync_interval": "5s"
			},
			"index": {
				"number_of_replicas": %d
			}
		},
		"mappings": {
			"properties": {
				"timestamp": {
					"type": "date",
					"format": "strict_date_optional_time||epoch_millis"
				},
				"level": {
					"type": "keyword"
				},
				"service": {
					"type": "keyword"
				},
				"message": {
					"type": "text",
					"fields": {
						"keyword": {
							"type": "keyword",
							"ignore_above": 256
						}
					}
				},
				"metadata": {
					"type": "object",
					"enabled": true
				},
				"trace_id": {
					"type": "keyword"
				},
				"host": {
					"type": "keyword"
				}
			}
		}
	}`, c.shards, c.replicas, c.replicas)

	res, err = c.es.Indices.Create(
		c.index,
		c.es.Indices.Create.WithBody(strings.NewReader(mapping)),
	)
	if err != nil {
		return fmt.Errorf("error creating index: %w", err)
	}
	defer res.Body.Close()

	if res.IsError() {
		return fmt.Errorf("error creating index: %s", res.String())
	}

	log.Printf("Created index %s (shards: %d, replicas: %d, refresh: disabled, translog: async)",
		c.index, c.shards, c.replicas)
	return nil
}

// BulkIndex indexes multiple logs in a single request
func (c *Client) BulkIndex(ctx context.Context, logs []models.Log) error {
	if len(logs) == 0 {
		return nil
	}

	// Pre-build the meta line once (same for every doc in this index)
	metaLine := []byte(fmt.Sprintf(`{"index":{"_index":"%s"}}`, c.index))
	metaLine = append(metaLine, '\n')

	var buf bytes.Buffer
	buf.Grow(len(logs) * 600) // pre-allocate ~600 bytes per doc

	for _, logEntry := range logs {
		buf.Write(metaLine)
		docJSON, err := json.Marshal(logEntry)
		if err != nil {
			return fmt.Errorf("error marshaling log: %w", err)
		}
		buf.Write(docJSON)
		buf.WriteByte('\n')
	}

	req := esapi.BulkRequest{
		Body: &buf,
	}

	res, err := req.Do(ctx, c.es)
	if err != nil {
		return fmt.Errorf("error executing bulk request: %w", err)
	}
	defer res.Body.Close()

	if res.IsError() {
		return fmt.Errorf("bulk request failed: %s", res.String())
	}

	log.Printf("Successfully indexed %d logs", len(logs))
	return nil
}

// Search performs a search query on the logs
func (c *Client) Search(ctx context.Context, req models.SearchRequest) (*models.SearchResponse, error) {
	// Build query
	query := c.buildQuery(req)

	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(query); err != nil {
		return nil, fmt.Errorf("error encoding query: %w", err)
	}

	// Execute search
	res, err := c.es.Search(
		c.es.Search.WithContext(ctx),
		c.es.Search.WithIndex(c.index),
		c.es.Search.WithBody(&buf),
		c.es.Search.WithTrackTotalHits(true),
		c.es.Search.WithFrom(req.Offset),
		c.es.Search.WithSize(req.Limit),
		c.es.Search.WithSort("timestamp:desc"),
	)
	if err != nil {
		return nil, fmt.Errorf("error executing search: %w", err)
	}
	defer res.Body.Close()

	if res.IsError() {
		return nil, fmt.Errorf("search request failed: %s", res.String())
	}

	// Parse response
	var result map[string]interface{}
	if err := json.NewDecoder(res.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("error parsing response: %w", err)
	}

	hits := result["hits"].(map[string]interface{})
	total := int(hits["total"].(map[string]interface{})["value"].(float64))
	
	var logs []models.Log
	for _, hit := range hits["hits"].([]interface{}) {
		source := hit.(map[string]interface{})["_source"]
		logJSON, _ := json.Marshal(source)
		var logEntry models.Log
		if err := json.Unmarshal(logJSON, &logEntry); err == nil {
			logs = append(logs, logEntry)
		}
	}

	return &models.SearchResponse{
		Total: total,
		Logs:  logs,
	}, nil
}

// buildQuery builds an Elasticsearch query from the search request
func (c *Client) buildQuery(req models.SearchRequest) map[string]interface{} {
	must := []map[string]interface{}{}

	// Time range filter
	if req.StartTime != "" || req.EndTime != "" {
		rangeQuery := map[string]interface{}{
			"range": map[string]interface{}{
				"timestamp": map[string]interface{}{},
			},
		}
		if req.StartTime != "" {
			rangeQuery["range"].(map[string]interface{})["timestamp"].(map[string]interface{})["gte"] = req.StartTime
		}
		if req.EndTime != "" {
			rangeQuery["range"].(map[string]interface{})["timestamp"].(map[string]interface{})["lte"] = req.EndTime
		}
		must = append(must, rangeQuery)
	}

	// Level filter
	if req.Level != "" {
		must = append(must, map[string]interface{}{
			"term": map[string]interface{}{
				"level": req.Level,
			},
		})
	}

	// Service filter
	if req.Service != "" {
		must = append(must, map[string]interface{}{
			"term": map[string]interface{}{
				"service": req.Service,
			},
		})
	}

	// TraceID filter
	if req.TraceID != "" {
		must = append(must, map[string]interface{}{
			"term": map[string]interface{}{
				"trace_id": req.TraceID,
			},
		})
	}

	// Host filter
	if req.Host != "" {
		must = append(must, map[string]interface{}{
			"term": map[string]interface{}{
				"host": req.Host,
			},
		})
	}

	// Message search (full-text)
	if req.Message != "" {
		must = append(must, map[string]interface{}{
			"match": map[string]interface{}{
				"message": req.Message,
			},
		})
	}

	// If no filters, match all
	if len(must) == 0 {
		return map[string]interface{}{
			"query": map[string]interface{}{
				"match_all": map[string]interface{}{},
			},
		}
	}

	return map[string]interface{}{
		"query": map[string]interface{}{
			"bool": map[string]interface{}{
				"must": must,
			},
		},
	}
}

// Ping checks if Elasticsearch is reachable
func (c *Client) Ping(ctx context.Context) error {
	res, err := c.es.Ping(c.es.Ping.WithContext(ctx))
	if err != nil {
		return err
	}
	defer res.Body.Close()

	if res.IsError() {
		return fmt.Errorf("elasticsearch ping failed: %s", res.String())
	}
	return nil
}
