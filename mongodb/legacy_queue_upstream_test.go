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
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	persistencetests "go.temporal.io/server/common/persistence/persistence-tests"
	"go.temporal.io/server/common/persistence/serialization"
)

type legacyQueueUpstreamSuite struct {
	*persistencetests.QueuePersistenceSuite
}

func (*legacyQueueUpstreamSuite) SetupSuite()    {}
func (*legacyQueueUpstreamSuite) TearDownSuite() {}

func TestUpstreamLegacyQueue(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_legacy_upstream_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	require.NoError(t, InitializeSchema(ctx, db))
	factory := (&Factory{}).NewFactory(config.CustomDatastoreConfig{Name: "mongodb", IndexName: "test", Options: map[string]any{"uri": uri, "database": db.Name()}}, nil, "test", nil, nil, nil)
	t.Cleanup(factory.Close)
	raw, err := factory.NewQueue(persistence.NamespaceReplicationQueueType)
	require.NoError(t, err)
	queue, err := persistence.NewNamespaceReplicationQueue(raw, serialization.NewSerializer(), "test", metrics.NoopMetricsHandler, log.NewNoopLogger())
	require.NoError(t, err)
	t.Cleanup(queue.Close)
	base := &persistencetests.TestBase{NamespaceReplicationQueue: queue}
	suite.Run(t, &legacyQueueUpstreamSuite{&persistencetests.QueuePersistenceSuite{TestBase: base}})
}
