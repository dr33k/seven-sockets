package messaging

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"seven.com/sockets/pkg/db/mongodb"
)

func EnsureMsgIndexes() error {
	if mongodb.DB == nil {
		return fmt.Errorf("uninitialized Mongo DB Pool")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	collection := mongodb.DB.Collection("messages")

	indexModel := mongo.IndexModel{
		Keys: bson.D{
			{Key: "to", Value: 1},
			{Key: "status", Value: 1},
			{Key: "sent_at", Value: 1},
		},
		Options: options.Index().SetName("idx_to_status_sent_at"),
	}

	_, err := collection.Indexes().CreateOne(ctx, indexModel)
	if err != nil {
		return fmt.Errorf("failed to create compound index on messages: %w", err)
	}

	return nil
}