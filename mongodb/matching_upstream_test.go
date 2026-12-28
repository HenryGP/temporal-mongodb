//go:build integration

package mongodb

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	persistencetests "go.temporal.io/server/common/persistence/tests"
)

func TestUpstreamMatching(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_matching_upstream_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	require.NoError(t, InitializeSchema(ctx, db))
	factory := (&Factory{}).NewFactory(config.CustomDatastoreConfig{Name: "mongodb", IndexName: "test", Options: map[string]any{"uri": uri, "database": db.Name()}}, nil, "test", nil, nil, nil)
	t.Cleanup(factory.Close)
	store, err := factory.NewTaskStore()
	require.NoError(t, err)
	fair, err := factory.NewFairTaskStore()
	require.NoError(t, err)
	t.Run("queues", func(t *testing.T) { suite.Run(t, persistencetests.NewTaskQueueSuite(t, store, log.NewNoopLogger())) })
	t.Run("tasks", func(t *testing.T) {
		suite.Run(t, persistencetests.NewTaskQueueTaskSuite(t, store, log.NewNoopLogger()))
	})
	t.Run("fair", func(t *testing.T) {
		suite.Run(t, persistencetests.NewTaskQueueFairTaskSuite(t, fair, log.NewNoopLogger()))
	})
	t.Run("userdata", func(t *testing.T) {
		suite.Run(t, persistencetests.NewTaskQueueUserDataSuite(t, store, log.NewNoopLogger()))
	})
}
