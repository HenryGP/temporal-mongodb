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
	"go.temporal.io/server/common/persistence/serialization"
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

func TestHistoryNodeReads(t *testing.T) {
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
	db := client.Database("temporal_history_read_test_" + bson.NewObjectID().Hex())
	defer func() { require.NoError(t, db.Drop(context.Background())) }()
	require.NoError(t, InitializeSchema(ctx, db))
	indexes, err := db.Collection("history_nodes").Indexes().ListSpecifications(ctx)
	require.NoError(t, err)
	var foundIndex bool
	for _, index := range indexes {
		if index.Name == "history_node_order" {
			foundIndex = true
		}
	}
	require.True(t, foundIndex)
	serializer := serialization.NewSerializer()
	s := &historyRecords{nodes: db.Collection("history_nodes"), branches: db.Collection("history_branches"), branchUtil: persistence.NewHistoryBranchUtil(serializer)}
	branch := &persistencespb.HistoryBranch{TreeId: "00000000-0000-0000-0000-000000000001", BranchId: "00000000-0000-0000-0000-000000000002"}
	branchBlob, err := serializer.HistoryBranchToBlob(branch)
	require.NoError(t, err)
	events := &commonpb.DataBlob{Data: []byte("event"), EncodingType: enumspb.ENCODING_TYPE_PROTO3}
	for _, item := range []struct{ node, transaction int64 }{{1, 4}, {1, 9}, {3, 5}, {5, 6}, {9, 7}} {
		require.NoError(t, s.AppendHistoryNodes(ctx, &persistence.InternalAppendHistoryNodesRequest{ShardID: 1, BranchInfo: branch, Node: persistence.InternalHistoryNode{NodeID: item.node, TransactionID: item.transaction, PrevTransactionID: 2, Events: events}}))
	}
	require.NoError(t, s.AppendHistoryNodes(ctx, &persistence.InternalAppendHistoryNodesRequest{ShardID: 2, BranchInfo: branch, Node: persistence.InternalHistoryNode{NodeID: 3, TransactionID: 99, Events: events}}))
	for _, tc := range []struct {
		name    string
		reverse bool
		want    []historyPageToken
	}{
		{"forward", false, []historyPageToken{{1, 9}, {1, 4}, {3, 5}, {5, 6}}},
		{"reverse", true, []historyPageToken{{5, 6}, {3, 5}, {1, 4}, {1, 9}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &persistence.InternalReadHistoryBranchRequest{BranchToken: branchBlob.GetData(), BranchID: branch.GetBranchId(), ShardID: 1, MinNodeID: 1, MaxNodeID: 9, PageSize: 2, ReverseOrder: tc.reverse}
			var got []historyPageToken
			for {
				page, err := s.ReadHistoryBranch(ctx, req)
				require.NoError(t, err)
				for _, node := range page.Nodes {
					require.Equal(t, events, node.Events)
					got = append(got, historyPageToken{node.NodeID, node.TransactionID})
				}
				if len(page.NextPageToken) == 0 {
					break
				}
				req.NextPageToken = page.NextPageToken
			}
			require.Equal(t, tc.want, got)
		})
	}
	metadata, err := s.ReadHistoryBranch(ctx, &persistence.InternalReadHistoryBranchRequest{BranchToken: branchBlob.GetData(), BranchID: branch.GetBranchId(), ShardID: 1, MinNodeID: 1, MaxNodeID: 3, PageSize: 5, MetadataOnly: true})
	require.NoError(t, err)
	require.Len(t, metadata.Nodes, 2)
	require.Empty(t, metadata.Nodes[0].Events.GetData())
	_, err = s.ReadHistoryBranch(ctx, &persistence.InternalReadHistoryBranchRequest{BranchToken: branchBlob.GetData(), BranchID: branch.GetBranchId(), ShardID: 1, MinNodeID: 1, MaxNodeID: 9, PageSize: 1, NextPageToken: []byte("bad")})
	require.ErrorContains(t, err, "invalid history page token")
	_, err = s.ReadHistoryBranch(ctx, &persistence.InternalReadHistoryBranchRequest{BranchToken: branchBlob.GetData(), BranchID: branch.GetBranchId(), ShardID: 1, MinNodeID: 1, MaxNodeID: 9, PageSize: 1, NextPageToken: []byte(`{"node_id":1}`)})
	require.ErrorContains(t, err, "invalid history page token")
}

func TestHistoryBranchForkAndTreeLookup(t *testing.T) {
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
	db := client.Database("temporal_history_tree_test_" + bson.NewObjectID().Hex())
	defer func() { require.NoError(t, db.Drop(context.Background())) }()
	require.NoError(t, InitializeSchema(ctx, db))
	serializer := serialization.NewSerializer()
	s := &historyRecords{nodes: db.Collection("history_nodes"), branches: db.Collection("history_branches"), branchUtil: persistence.NewHistoryBranchUtil(serializer)}
	branch := &persistencespb.HistoryBranch{TreeId: "00000000-0000-0000-0000-000000000001", BranchId: "00000000-0000-0000-0000-000000000002"}
	branchBlob, err := serializer.HistoryBranchToBlob(branch)
	require.NoError(t, err)
	first := &commonpb.DataBlob{Data: []byte("first tree info"), EncodingType: enumspb.ENCODING_TYPE_PROTO3}
	second := &commonpb.DataBlob{Data: []byte("second tree info"), EncodingType: enumspb.ENCODING_TYPE_PROTO3}
	request := &persistence.InternalForkHistoryBranchRequest{ShardID: 1, ForkBranchInfo: branch, NewBranchID: "00000000-0000-0000-0000-000000000003", TreeInfo: first}
	require.NoError(t, s.ForkHistoryBranch(ctx, request))
	require.NoError(t, s.ForkHistoryBranch(ctx, request))
	request.NewBranchID = "00000000-0000-0000-0000-000000000004"
	request.TreeInfo = second
	require.NoError(t, s.ForkHistoryBranch(ctx, request))
	request.ShardID = 2
	require.NoError(t, s.ForkHistoryBranch(ctx, request))
	result, err := s.GetHistoryTreeContainingBranch(ctx, &persistence.InternalGetHistoryTreeContainingBranchRequest{ShardID: 1, BranchToken: branchBlob.GetData()})
	require.NoError(t, err)
	require.ElementsMatch(t, []*commonpb.DataBlob{first, second}, result.TreeInfos)
	empty, err := s.GetHistoryTreeContainingBranch(ctx, &persistence.InternalGetHistoryTreeContainingBranchRequest{ShardID: 3, BranchToken: branchBlob.GetData()})
	require.NoError(t, err)
	require.Empty(t, empty.TreeInfos)
	require.Error(t, s.ForkHistoryBranch(ctx, &persistence.InternalForkHistoryBranchRequest{ForkBranchInfo: branch, TreeInfo: first, NewBranchID: "invalid"}))
	indexes, err := s.branches.Indexes().ListSpecifications(ctx)
	require.NoError(t, err)
	var found bool
	for _, index := range indexes {
		if index.Name == "history_branch_order" {
			found = true
		}
	}
	require.True(t, found)
}

func TestHistoryBranchDeletionAndListing(t *testing.T) {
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
	db := client.Database("temporal_history_delete_test_" + bson.NewObjectID().Hex())
	defer func() { require.NoError(t, db.Drop(context.Background())) }()
	require.NoError(t, InitializeSchema(ctx, db))
	s := &historyRecords{nodes: db.Collection("history_nodes"), branches: db.Collection("history_branches")}
	branch := &persistencespb.HistoryBranch{TreeId: "00000000-0000-0000-0000-000000000001", BranchId: "00000000-0000-0000-0000-000000000002"}
	other := &persistencespb.HistoryBranch{TreeId: branch.TreeId, BranchId: "00000000-0000-0000-0000-000000000003"}
	events := &commonpb.DataBlob{Data: []byte("event"), EncodingType: enumspb.ENCODING_TYPE_PROTO3}
	for _, item := range []struct {
		shard  int32
		branch *persistencespb.HistoryBranch
		node   int64
	}{{1, branch, 1}, {1, branch, 5}, {1, other, 5}, {2, branch, 5}} {
		req := &persistence.InternalAppendHistoryNodesRequest{ShardID: item.shard, BranchInfo: item.branch, IsNewBranch: true, TreeInfo: events, Node: persistence.InternalHistoryNode{NodeID: item.node, TransactionID: 1, Events: events}}
		require.NoError(t, s.AppendHistoryNodes(ctx, req))
	}
	var branches []persistence.InternalHistoryBranchDetail
	var token []byte
	for {
		page, err := s.GetAllHistoryTreeBranches(ctx, &persistence.GetAllHistoryTreeBranchesRequest{PageSize: 1, NextPageToken: token})
		require.NoError(t, err)
		branches = append(branches, page.Branches...)
		if len(page.NextPageToken) == 0 {
			break
		}
		token = page.NextPageToken
	}
	require.Len(t, branches, 3)
	require.Equal(t, []string{branch.BranchId, other.BranchId, branch.BranchId}, []string{branches[0].BranchID, branches[1].BranchID, branches[2].BranchID})
	_, err = s.GetAllHistoryTreeBranches(ctx, &persistence.GetAllHistoryTreeBranchesRequest{PageSize: 1, NextPageToken: []byte(`{"shard_id":1}`)})
	require.ErrorContains(t, err, "invalid history branch page token")
	request := &persistence.InternalDeleteHistoryBranchRequest{ShardID: 1, BranchInfo: branch, BranchRanges: []persistence.InternalDeleteHistoryBranchRange{{BranchId: branch.BranchId, BeginNodeId: 5}}}
	otherClient, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	defer func() { require.NoError(t, otherClient.Disconnect(context.Background())) }()
	failing := &historyRecords{branches: s.branches, nodes: otherClient.Database(db.Name()).Collection("history_nodes")}
	require.Error(t, failing.DeleteHistoryBranch(ctx, request))
	branchCount, err := s.branches.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.Equal(t, int64(3), branchCount)
	nodes, err := s.nodes.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.Equal(t, int64(4), nodes)
	require.NoError(t, s.DeleteHistoryBranch(ctx, request))
	require.NoError(t, s.DeleteHistoryBranch(ctx, request))
	nodes, err = s.nodes.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.Equal(t, int64(3), nodes)
	branchCount, err = s.branches.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.Equal(t, int64(2), branchCount)
	request.BranchInfo = other
	request.BranchRanges = []persistence.InternalDeleteHistoryBranchRange{{BranchId: "invalid", BeginNodeId: 1}}
	require.Error(t, s.DeleteHistoryBranch(ctx, request))
	branchCount, err = s.branches.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.Equal(t, int64(2), branchCount)
}
