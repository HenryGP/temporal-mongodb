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
	persistencetests "go.temporal.io/server/common/persistence/persistence-tests"
	"go.temporal.io/server/common/persistence/serialization"
)

type mongoNamespaceSuite struct {
	*persistencetests.MetadataPersistenceSuiteV2
}

func (*mongoNamespaceSuite) TearDownSuite() {}
func (s *mongoNamespaceSuite) TestRenameNamespaceCassandra() {
	s.T().Skip("Cassandra-specific rename semantics")
}

type mongoClusterSuite struct {
	*persistencetests.ClusterMetadataManagerSuite
}

func (*mongoClusterSuite) TearDownSuite() {}

func metadataSuiteFactory(t *testing.T) persistence.DataStoreFactory {
	t.Helper()
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_metadata_suite_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	require.NoError(t, InitializeSchema(t.Context(), db))
	factory := (&Factory{}).NewFactory(config.CustomDatastoreConfig{Name: "mongodb", IndexName: "test", Options: map[string]any{"uri": uri, "database": db.Name()}}, nil, "test", nil, nil, nil)
	t.Cleanup(factory.Close)
	return factory
}

func TestMongoNamespaceSuite(t *testing.T) {
	factory := metadataSuiteFactory(t)
	store, err := factory.NewMetadataStore()
	require.NoError(t, err)
	manager := persistence.NewMetadataManagerImpl(store, serialization.NewSerializer(), log.NewNoopLogger(), "active")
	base := &persistencetests.TestBase{MetadataManager: manager, Logger: log.NewNoopLogger()}
	suite.Run(t, &mongoNamespaceSuite{MetadataPersistenceSuiteV2: &persistencetests.MetadataPersistenceSuiteV2{TestBase: base}})
}

func TestMongoClusterMetadataSuite(t *testing.T) {
	factory := metadataSuiteFactory(t)
	store, err := factory.NewClusterMetadataStore()
	require.NoError(t, err)
	manager := persistence.NewClusterMetadataManagerImpl(store, serialization.NewSerializer(), "test", log.NewNoopLogger())
	base := &persistencetests.TestBase{ClusterMetadataManager: manager, Logger: log.NewNoopLogger()}
	suite.Run(t, &mongoClusterSuite{ClusterMetadataManagerSuite: &persistencetests.ClusterMetadataManagerSuite{TestBase: base}})
}
