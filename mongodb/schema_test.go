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
	_, err = db.Collection("schema_metadata").UpdateOne(ctx, bson.D{{Key: "_id", Value: "core"}}, bson.D{{Key: "$set", Value: bson.D{{Key: "version", Value: 1}}}})
	require.NoError(t, err)
	require.ErrorContains(t, InitializeSchema(ctx, db), "unsupported mongodb schema version")
	var marker struct {
		Version int32 `bson:"version"`
	}
	require.NoError(t, db.Collection("schema_metadata").FindOne(ctx, bson.D{{Key: "_id", Value: "core"}}).Decode(&marker))
	require.Equal(t, int32(1), marker.Version)
}
