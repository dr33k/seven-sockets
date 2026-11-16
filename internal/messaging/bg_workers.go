package messaging

import (
	"context"
	"log"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"seven.com/sockets/pkg/db/mongodb"
	"seven.com/sockets/pkg/db/rmq"
)

type OutboxRelay struct {
	collection *mongo.Collection
	interval   time.Duration
	batchSize  int64
}

func NewOutboxRelay(collectionName string, interval time.Duration, batchSize int64) *OutboxRelay {
	return &OutboxRelay{
		collection: mongodb.DB.Collection(collectionName),
		interval:   interval,
		batchSize:  batchSize,
	}
}

func (r *OutboxRelay) Start(ctx context.Context, xName, xRoutingKey string) {
	const handler = "OutboxRelay"
	tick := time.NewTicker(r.interval)
	defer tick.Stop()

	log.Printf("[%s] Worker started successfully", handler)

	for{
		select{
		case <- ctx.Done():
			log.Printf("[%s] Worker shutting down...", handler)
			return
		case <- tick.C:
			if err:=r.processBatch(handler, ctx, xName, xRoutingKey); err != nil{
				log.Printf("[%s] Error processing outbox batch: %v",handler, err)
			}
		}
	}
}

func (r *OutboxRelay) processBatch(handler string, ctx context.Context, xName, xRoutingKey string) error {
	opCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	// 1. Fetch a batch of pending events (sorted FIFO by _id/timestamp)
	opts := options.Find().
		SetLimit(r.batchSize).
		SetSort(bson.D{{Key: "_id", Value: 1}})

	cursor, err := r.collection.Find(opCtx, bson.M{}, opts)
	if err != nil {
		return err
	}
	defer cursor.Close(opCtx)

	var events []rmq.Event
	if err := cursor.All(opCtx, &events); err != nil {
		return err
	}

	if len(events) == 0 {
		return nil // Nothing to process
	}

	// 2. Process each event
	for _, ev := range events {
		// Publish to RabbitMQ
		err := rmq.PubEvent(xName, xRoutingKey, rmq.Event{
			ID: ev.ID,
			AcctID:    ev.AcctID,
			Type:      ev.Type,
			Payload:   ev.Payload,
			Timestamp: ev.Timestamp,
		})

		if err != nil {
			// If RabbitMQ is down, stop processing this batch and try again on the next tick
			log.Printf("[%s] Failed to publish event %s to RabbitMQ: %v", handler, ev.ID.Hex(), err)
			return err
		}

		// 3. Successfully published! Remove from outbox so it never duplicates
		_, err = r.collection.DeleteOne(opCtx, bson.M{"_id": ev.ID})
		if err != nil {
			log.Printf("[%s] CRITICAL: Published event %s but failed to delete from outbox: %v",handler, ev.ID.Hex(), err)
			// (If delete fails, it might republish on the next tick, which is safe because your consumers are idempotent)
			continue
		}
	}

	return nil
}
