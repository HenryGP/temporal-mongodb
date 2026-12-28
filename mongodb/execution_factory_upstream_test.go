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
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	persistencetests "go.temporal.io/server/common/persistence/tests"
)

func executionSuiteStores(t *testing.T) (persistence.ShardStore, persistence.ExecutionStore) {
	t.Helper()
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_execution_suite_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	require.NoError(t, InitializeSchema(t.Context(), db))
	factory := (&Factory{}).NewFactory(config.CustomDatastoreConfig{Name: "mongodb", IndexName: "test", Options: map[string]any{"uri": uri, "database": db.Name()}}, nil, "test", nil, nil, nil)
	t.Cleanup(factory.Close)
	shard, err := factory.NewShardStore()
	require.NoError(t, err)
	execution, err := factory.NewExecutionStore()
	require.NoError(t, err)
	return shard, execution
}

func TestMongoExecutionMutableStateSuite(t *testing.T) {
	shard, execution := executionSuiteStores(t)
	suite.Run(t, persistencetests.NewExecutionMutableStateSuite(t, shard, execution, serialization.NewSerializer(), log.NewNoopLogger()))
}

func TestMongoExecutionTaskSuite(t *testing.T) {
	shard, execution := executionSuiteStores(t)
	suite.Run(t, persistencetests.NewExecutionMutableStateTaskSuite(t, shard, execution, serialization.NewSerializer(), log.NewNoopLogger()))
}

func TestMongoShardSuite(t *testing.T) {
	shard, _ := executionSuiteStores(t)
	suite.Run(t, persistencetests.NewShardSuite(t, shard, serialization.NewSerializer(), log.NewNoopLogger()))
}

func TestMongoHistoryEventsSuite(t *testing.T) {
	_, execution := executionSuiteStores(t)
	suite.Run(t, persistencetests.NewHistoryEventsSuite(t, execution, log.NewNoopLogger()))
}
