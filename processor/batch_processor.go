package processor

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/sipun/mochapot/models"
	"github.com/sipun/mochapot/storage"
)

// BatchProcessor handles batching and indexing of logs
type BatchProcessor struct {
	store        storage.Storage
	normalChan   chan models.Log
	priorityChan chan models.Log
	batchSize    int
	batchTimeout time.Duration
	numWorkers   int
}

// NewBatchProcessor creates a new batch processor
func NewBatchProcessor(store storage.Storage, normalChan, priorityChan chan models.Log, batchSize int, batchTimeout time.Duration, numWorkers int) *BatchProcessor {
	if numWorkers < 1 {
		numWorkers = 1
	}
	return &BatchProcessor{
		store:        store,
		normalChan:   normalChan,
		priorityChan: priorityChan,
		batchSize:    batchSize,
		batchTimeout: batchTimeout,
		numWorkers:   numWorkers,
	}
}

// Start starts the batch processor with concurrent workers
func (bp *BatchProcessor) Start(ctx context.Context) {
	log.Printf("Batch processor started (size: %d, timeout: %v, workers: %d)", bp.batchSize, bp.batchTimeout, bp.numWorkers)

	var wg sync.WaitGroup
	for i := 0; i < bp.numWorkers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			bp.worker(ctx, workerID)
		}(i)
	}

	wg.Wait()
	log.Println("All batch processor workers stopped")
}

// worker is a single batch processing goroutine
func (bp *BatchProcessor) worker(ctx context.Context, workerID int) {
	batch := make([]models.Log, 0, bp.batchSize)
	ticker := time.NewTicker(bp.batchTimeout)
	defer ticker.Stop()

	for {
		// Priority Select: Check priority channel first
		select {
		case logEntry, ok := <-bp.priorityChan:
			if !ok {
				goto end
			}
			batch = append(batch, logEntry)
			if len(batch) >= bp.batchSize {
				bp.flushBatch(ctx, batch, workerID)
				batch = make([]models.Log, 0, bp.batchSize)
				ticker.Reset(bp.batchTimeout)
			}
			continue // Immediately try to get more priority logs
		default:
			// No priority logs, continue to main select
		}

		select {
		case <-ctx.Done():
			goto end
		case logEntry, ok := <-bp.priorityChan: // Check priority again in main select
			if !ok {
				goto end
			}
			batch = append(batch, logEntry)
			if len(batch) >= bp.batchSize {
				bp.flushBatch(ctx, batch, workerID)
				batch = make([]models.Log, 0, bp.batchSize)
				ticker.Reset(bp.batchTimeout)
			}
		case logEntry, ok := <-bp.normalChan:
			if !ok {
				goto end
			}
			batch = append(batch, logEntry)
			if len(batch) >= bp.batchSize {
				bp.flushBatch(ctx, batch, workerID)
				batch = make([]models.Log, 0, bp.batchSize)
				ticker.Reset(bp.batchTimeout)
			}
		case <-ticker.C:
			if len(batch) > 0 {
				bp.flushBatch(ctx, batch, workerID)
				batch = make([]models.Log, 0, bp.batchSize)
			}
		}
	}

end:
	// Flush remaining logs before shutdown
	if len(batch) > 0 {
		bp.flushBatch(ctx, batch, workerID)
	}
}

// flushBatch indexes the batch to the storage backend
func (bp *BatchProcessor) flushBatch(ctx context.Context, batch []models.Log, workerID int) {
	if err := bp.store.BulkIndex(ctx, batch); err != nil {
		log.Printf("[worker-%d] Error indexing batch: %v", workerID, err)
		return
	}
	log.Printf("[worker-%d] Flushed batch of %d logs", workerID, len(batch))
}

