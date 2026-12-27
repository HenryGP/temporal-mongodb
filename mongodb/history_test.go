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
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/persistence"
)

func TestHistoryNodeWrites(t *testing.T) {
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
	db := client.Database("temporal_history_test_" + bson.NewObjectID().Hex())
	defer func() { require.NoError(t, db.Drop(context.Background())) }()
	s := &historyRecords{nodes: db.Collection("history_nodes"), branches: db.Collection("history_branches")}
	branch := &persistencespb.HistoryBranch{TreeId: "00000000-0000-0000-0000-000000000001", BranchId: "00000000-0000-0000-0000-000000000002"}
	blob := &commonpb.DataBlob{Data: []byte("events"), EncodingType: enumspb.ENCODING_TYPE_PROTO3}
	tree := &commonpb.DataBlob{Data: []byte("tree"), EncodingType: enumspb.ENCODING_TYPE_PROTO3}
	req := &persistence.InternalAppendHistoryNodesRequest{ShardID: 1, BranchInfo: branch, IsNewBranch: true, TreeInfo: tree, Node: persistence.InternalHistoryNode{NodeID: 1, TransactionID: 7, PrevTransactionID: 3, Events: blob}}
	require.NoError(t, s.AppendHistoryNodes(ctx, req))
	require.NoError(t, s.AppendHistoryNodes(ctx, req))
	nodes, err := s.nodes.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.Equal(t, int64(1), nodes)
	branches, err := s.branches.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.Equal(t, int64(1), branches)
	failed := &persistence.InternalAppendHistoryNodesRequest{
		ShardID: 1, BranchInfo: &persistencespb.HistoryBranch{TreeId: branch.TreeId, BranchId: "00000000-0000-0000-0000-000000000003"}, IsNewBranch: true,
		TreeInfo: &commonpb.DataBlob{Data: make([]byte, 17<<20), EncodingType: enumspb.ENCODING_TYPE_PROTO3}, Node: req.Node,
	}
	require.Error(t, s.AppendHistoryNodes(ctx, failed))
	nodes, err = s.nodes.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.Equal(t, int64(1), nodes)
	branches, err = s.branches.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.Equal(t, int64(1), branches)
	req.IsNewBranch = false
	req.Node.TransactionID = 8
	require.NoError(t, s.AppendHistoryNodes(ctx, req))
	nodes, err = s.nodes.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.Equal(t, int64(2), nodes)
	require.NoError(t, s.DeleteHistoryNodes(ctx, &persistence.InternalDeleteHistoryNodesRequest{ShardID: 1, BranchInfo: branch, NodeID: 1, TransactionID: 7}))
	require.NoError(t, s.DeleteHistoryNodes(ctx, &persistence.InternalDeleteHistoryNodesRequest{ShardID: 1, BranchInfo: branch, NodeID: 1, TransactionID: 7}))
	nodes, err = s.nodes.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.Equal(t, int64(1), nodes)
	ancestor := &persistencespb.HistoryBranch{TreeId: branch.TreeId, BranchId: branch.BranchId, Ancestors: []*persistencespb.HistoryBranchRange{{EndNodeId: 5}}}
	err = s.DeleteHistoryNodes(ctx, &persistence.InternalDeleteHistoryNodesRequest{ShardID: 1, BranchInfo: ancestor, NodeID: 1, TransactionID: 8})
	var invalid *persistence.InvalidPersistenceRequestError
	require.ErrorAs(t, err, &invalid)
}
