package mongodb

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestInitializeSchema(t *testing.T) {
	t.Parallel()
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Disconnect(context.Background())) }()
	db := client.Database("temporal_schema_test_" + bson.NewObjectID().Hex())
	defer func() { require.NoError(t, db.Drop(context.Background())) }()

	require.NoError(t, InitializeSchema(ctx, db))
	require.NoError(t, InitializeSchema(ctx, db))
	_, err = db.Collection("namespaces").InsertOne(ctx, bson.D{{Key: "_id", Value: "first"}, {Key: "name", Value: "same"}})
	require.NoError(t, err)
	_, err = db.Collection("namespaces").InsertOne(ctx, bson.D{{Key: "_id", Value: "second"}, {Key: "name", Value: "same"}})
	require.True(t, mongo.IsDuplicateKeyError(err))
	_, err = db.Collection("namespace_metadata").DeleteOne(ctx, bson.D{{Key: "_id", Value: "global"}})
	require.NoError(t, err)
	require.ErrorContains(t, InitializeSchema(ctx, db), "namespace metadata is missing")
	_, err = db.Collection("schema_metadata").UpdateOne(ctx, bson.D{{Key: "_id", Value: "core"}}, bson.D{{Key: "$set", Value: bson.D{{Key: "version", Value: 2}}}})
	require.NoError(t, err)
	require.ErrorContains(t, InitializeSchema(ctx, db), "unsupported mongodb schema version")
	var marker struct {
		Version int32 `bson:"version"`
	}
	require.NoError(t, db.Collection("schema_metadata").FindOne(ctx, bson.D{{Key: "_id", Value: "core"}}).Decode(&marker))
	require.Equal(t, int32(2), marker.Version)
}

func TestSchemaUpgradeFromVersionZero(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_schema_upgrade_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	_, err = db.Collection("schema_metadata").InsertOne(ctx, bson.D{{Key: "_id", Value: "core"}, {Key: "version", Value: int32(0)}})
	require.NoError(t, err)
	_, err = db.Collection("namespace_metadata").InsertOne(ctx, bson.D{{Key: "_id", Value: "global"}, {Key: "notification_version", Value: int64(17)}})
	require.NoError(t, err)
	_, err = db.Collection("namespaces").InsertOne(ctx, bson.D{{Key: "_id", Value: "existing"}, {Key: "name", Value: "existing"}})
	require.NoError(t, err)
	require.NoError(t, InitializeSchema(ctx, db))
	require.NoError(t, InitializeSchema(ctx, db))
	var marker struct {
		Version int32 `bson:"version"`
	}
	require.NoError(t, db.Collection("schema_metadata").FindOne(ctx, bson.D{{Key: "_id", Value: "core"}}).Decode(&marker))
	require.EqualValues(t, 1, marker.Version)
	var metadata struct {
		Version int64 `bson:"notification_version"`
	}
	require.NoError(t, db.Collection("namespace_metadata").FindOne(ctx, bson.D{{Key: "_id", Value: "global"}}).Decode(&metadata))
	require.EqualValues(t, 17, metadata.Version)
	require.NoError(t, db.Collection("namespaces").FindOne(ctx, bson.D{{Key: "_id", Value: "existing"}}).Err())
	require.NoError(t, verifyExecutionSchema(ctx, db))
}

func TestSchemaUpgradeRecoveryAndConcurrentInitialization(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_schema_retry_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	_, err = db.Collection("schema_metadata").InsertOne(ctx, bson.D{{Key: "_id", Value: "core"}, {Key: "version", Value: int32(0)}})
	require.NoError(t, err)
	_, err = db.Collection("history_nodes").Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "wrong", Value: 1}}, Options: options.Index().SetName("history_node_order")})
	require.NoError(t, err)
	require.Error(t, InitializeSchema(ctx, db))
	var marker struct {
		Version int32 `bson:"version"`
	}
	require.NoError(t, db.Collection("schema_metadata").FindOne(ctx, bson.D{{Key: "_id", Value: "core"}}).Decode(&marker))
	require.EqualValues(t, 0, marker.Version)
	require.NoError(t, db.Collection("history_nodes").Indexes().DropOne(ctx, "history_node_order"))
	results := make(chan error, 4)
	for range 4 {
		go func() { results <- InitializeSchema(ctx, db) }()
	}
	for range 4 {
		require.NoError(t, <-results)
	}
	require.NoError(t, db.Collection("schema_metadata").FindOne(ctx, bson.D{{Key: "_id", Value: "core"}}).Decode(&marker))
	require.EqualValues(t, 1, marker.Version)
	require.NoError(t, verifyExecutionSchema(ctx, db))
}
