package mongodb

import (
	"context"
	"errors"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

// InitializeSchema verifies the initial marker and prepares namespace metadata.
// Version zero records the scaffold state and does not indicate complete stores.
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
	collectionOptions := options.Collection().SetWriteConcern(writeconcern.Majority())
	namespaces := database.Collection("namespaces", collectionOptions)
	_, err = namespaces.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "name", Value: 1}}, Options: options.Index().SetUnique(true).SetName("namespace_name_unique")})
	if err != nil {
		return fmt.Errorf("create namespace name index: %w", err)
	}
	metadata := database.Collection("namespace_metadata", collectionOptions)
	err = metadata.FindOne(ctx, bson.D{{Key: "_id", Value: "global"}}).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		count, countErr := namespaces.CountDocuments(ctx, bson.D{}, options.Count().SetLimit(1))
		if countErr != nil {
			return fmt.Errorf("check existing namespaces: %w", countErr)
		}
		if count > 0 {
			if err := metadata.FindOne(ctx, bson.D{{Key: "_id", Value: "global"}}).Err(); err != nil {
				return errors.New("namespace metadata is missing for existing namespace records")
			}
		}
	} else if err != nil {
		return fmt.Errorf("read namespace metadata: %w", err)
	}
	_, err = metadata.UpdateOne(ctx, bson.D{{Key: "_id", Value: "global"}}, bson.D{{Key: "$setOnInsert", Value: bson.D{{Key: "notification_version", Value: int64(1)}}}}, options.UpdateOne().SetUpsert(true))
	if err != nil && !mongo.IsDuplicateKeyError(err) {
		return fmt.Errorf("initialize namespace metadata: %w", err)
	}
	return nil
}
