package mongodb

import (
	"context"
	"errors"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// InitializeSchema creates the initial schema marker or verifies its version.
// Version zero records the scaffold state and does not create persistence stores.
func InitializeSchema(ctx context.Context, database *mongo.Database) error {
	collection := database.Collection("schema_metadata")
	filter := bson.D{{Key: "_id", Value: "core"}}
	update := bson.D{{Key: "$setOnInsert", Value: bson.D{{Key: "version", Value: int32(0)}}}}
	_, err := collection.UpdateOne(ctx, filter, update, options.UpdateOne().SetUpsert(true))
	if err != nil && !mongo.IsDuplicateKeyError(err) {
		return fmt.Errorf("initialize schema marker: %w", err)
	}
	var marker struct {
		Version *int32 `bson:"version"`
	}
	if err := collection.FindOne(ctx, filter).Decode(&marker); err != nil {
		return fmt.Errorf("read schema marker: %w", err)
	}
	if marker.Version == nil || *marker.Version != 0 {
		return errors.New("unsupported mongodb schema version: expected 0")
	}
	return nil
}
