package storage

import (
	"context"

	"github.com/sipun/mochapot/models"
)

// Storage defines the interface for log storage backends.
type Storage interface {
	// BulkIndex inserts multiple logs in a single batch operation.
	BulkIndex(ctx context.Context, logs []models.Log) error

	// Search queries logs based on the given search criteria.
	Search(ctx context.Context, req models.SearchRequest) (*models.SearchResponse, error)

	// Ping checks if the storage backend is reachable.
	Ping(ctx context.Context) error
}
