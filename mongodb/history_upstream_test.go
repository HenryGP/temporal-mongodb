//go:build integration

package mongodb

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/persistence"
	persistencetests "go.temporal.io/server/common/persistence/persistence-tests"
	"go.temporal.io/server/common/persistence/serialization"
)

// historyTestStore exposes only the history methods to the upstream test suite.
// The embedded interface is intentionally unset: non-history operations must not be used by this test.
type historyTestStore struct {
	persistence.ExecutionStore
	history *historyRecords
}

func (s *historyTestStore) Close()          {}
func (s *historyTestStore) GetName() string { return "mongodb" }
func (s *historyTestStore) GetHistoryBranchUtil() persistence.HistoryBranchUtil {
	return s.history.branchUtil
}

func (s *historyTestStore) AppendHistoryNodes(ctx context.Context, req *persistence.InternalAppendHistoryNodesRequest) error {
	return s.history.AppendHistoryNodes(ctx, req)
}

func (s *historyTestStore) DeleteHistoryNodes(ctx context.Context, req *persistence.InternalDeleteHistoryNodesRequest) error {
	return s.history.DeleteHistoryNodes(ctx, req)
}

func (s *historyTestStore) ReadHistoryBranch(ctx context.Context, req *persistence.InternalReadHistoryBranchRequest) (*persistence.InternalReadHistoryBranchResponse, error) {
	return s.history.ReadHistoryBranch(ctx, req)
}

func (s *historyTestStore) ForkHistoryBranch(ctx context.Context, req *persistence.InternalForkHistoryBranchRequest) error {
	return s.history.ForkHistoryBranch(ctx, req)
}

func (s *historyTestStore) DeleteHistoryBranch(ctx context.Context, req *persistence.InternalDeleteHistoryBranchRequest) error {
	return s.history.DeleteHistoryBranch(ctx, req)
}

func (s *historyTestStore) GetHistoryTreeContainingBranch(ctx context.Context, req *persistence.InternalGetHistoryTreeContainingBranchRequest) (*persistence.InternalGetHistoryTreeContainingBranchResponse, error) {
	return s.history.GetHistoryTreeContainingBranch(ctx, req)
}

func (s *historyTestStore) GetAllHistoryTreeBranches(ctx context.Context, req *persistence.GetAllHistoryTreeBranchesRequest) (*persistence.InternalGetAllHistoryTreeBranchesResponse, error) {
	return s.history.GetAllHistoryTreeBranches(ctx, req)
}

type historyUpstreamSuite struct {
	*persistencetests.HistoryV2PersistenceSuite
}

func (*historyUpstreamSuite) SetupSuite()    {}
func (*historyUpstreamSuite) TearDownSuite() {}

func TestUpstreamHistorySuite(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Disconnect(context.Background())) }()
	db := client.Database("temporal_upstream_history_" + bson.NewObjectID().Hex())
	defer func() { require.NoError(t, db.Drop(context.Background())) }()
	require.NoError(t, InitializeSchema(ctx, db))
	serializer := serialization.NewSerializer()
	factory := (&Factory{}).NewFactory(config.CustomDatastoreConfig{Name: "mongodb", IndexName: "test", Options: map[string]any{"uri": uri, "database": db.Name()}}, nil, "test", nil, nil, serializer)
	defer factory.Close()
	store, err := factory.NewExecutionStore()
	require.NoError(t, err)
	manager := persistence.NewExecutionManager(store, serializer, nil, log.NewTestLogger(), func() int { return 4 * 1024 * 1024 }, func() bool { return false })
	base := &persistencetests.TestBase{ExecutionManager: manager, ShardInfo: &persistencespb.ShardInfo{ShardId: 10}}
	suite.Run(t, &historyUpstreamSuite{HistoryV2PersistenceSuite: &persistencetests.HistoryV2PersistenceSuite{TestBase: base}})
}
