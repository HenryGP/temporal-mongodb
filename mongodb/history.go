package mongodb

import (
	"context"
	"encoding/json"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/primitives"
)

// historyRecords holds the history operations being developed for the execution store.
type historyRecords struct {
	nodes      *mongo.Collection
	branches   *mongo.Collection
	branchUtil persistence.HistoryBranchUtil
}

type historyBranchKey struct {
	ShardID  int32  `bson:"shard_id"`
	TreeID   []byte `bson:"tree_id"`
	BranchID []byte `bson:"branch_id"`
}

type historyNodeKey struct {
	ShardID       int32  `bson:"shard_id"`
	TreeID        []byte `bson:"tree_id"`
	BranchID      []byte `bson:"branch_id"`
	NodeID        int64  `bson:"node_id"`
	TransactionID int64  `bson:"transaction_id"`
}

type historyPageToken struct {
	NodeID        int64 `json:"node_id"`
	TransactionID int64 `json:"transaction_id"`
}

type historyBranchPageToken struct {
	ShardID  int32  `json:"shard_id"`
	TreeID   []byte `json:"tree_id"`
	BranchID []byte `json:"branch_id"`
}

func (s *historyRecords) DeleteHistoryBranch(ctx context.Context, req *persistence.InternalDeleteHistoryBranchRequest) error {
	if req == nil || req.BranchInfo == nil {
		return serviceerror.NewInvalidArgument("history branch is required")
	}
	treeID, err := primitives.ParseUUID(req.BranchInfo.GetTreeId())
	if err != nil {
		return err
	}
	branchID, err := primitives.ParseUUID(req.BranchInfo.GetBranchId())
	if err != nil {
		return err
	}
	if len(treeID) == 0 || len(branchID) == 0 {
		return serviceerror.NewInvalidArgument("history tree and branch IDs are required")
	}
	type deleteRange struct {
		branchID []byte
		begin    int64
	}
	ranges := make([]deleteRange, 0, len(req.BranchRanges))
	for _, r := range req.BranchRanges {
		id, err := primitives.ParseUUID(r.BranchId)
		if err != nil {
			return err
		}
		if len(id) == 0 {
			return serviceerror.NewInvalidArgument("history range branch ID is required")
		}
		ranges = append(ranges, deleteRange{branchID: id, begin: r.BeginNodeId})
	}
	session, err := s.branches.Database().Client().StartSession()
	if err != nil {
		return serviceerror.NewUnavailablef("DeleteHistoryBranch: %v", err)
	}
	defer session.EndSession(ctx)
	transactionOptions := options.Transaction().SetReadConcern(readconcern.Snapshot()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	_, err = session.WithTransaction(ctx, func(tx context.Context) (any, error) {
		key := historyBranchKey{ShardID: req.ShardID, TreeID: treeID, BranchID: branchID}
		if _, err := s.branches.DeleteOne(tx, bson.D{{Key: "_id", Value: key}}); err != nil {
			return nil, err
		}
		for _, r := range ranges {
			filter := bson.D{{Key: "_id.shard_id", Value: req.ShardID}, {Key: "_id.tree_id", Value: []byte(treeID)}, {Key: "_id.branch_id", Value: r.branchID}, {Key: "_id.node_id", Value: bson.D{{Key: "$gte", Value: r.begin}}}}
			if _, err := s.nodes.DeleteMany(tx, filter); err != nil {
				return nil, err
			}
		}
		return nil, nil
	}, transactionOptions)
	if err != nil {
		return serviceerror.NewUnavailablef("DeleteHistoryBranch: %v", err)
	}
	return nil
}

func (s *historyRecords) GetAllHistoryTreeBranches(ctx context.Context, req *persistence.GetAllHistoryTreeBranchesRequest) (*persistence.InternalGetAllHistoryTreeBranchesResponse, error) {
	if req == nil || req.PageSize <= 0 {
		return nil, serviceerror.NewInvalidArgument("positive page size is required")
	}
	filter := bson.D{}
	if len(req.NextPageToken) > 0 {
		var token struct {
			ShardID  *int32 `json:"shard_id"`
			TreeID   []byte `json:"tree_id"`
			BranchID []byte `json:"branch_id"`
		}
		if err := json.Unmarshal(req.NextPageToken, &token); err != nil || token.ShardID == nil || len(token.TreeID) != 16 || len(token.BranchID) != 16 {
			return nil, serviceerror.NewInvalidArgument("invalid history branch page token")
		}
		filter = bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "_id.shard_id", Value: bson.D{{Key: "$gt", Value: *token.ShardID}}}},
			bson.D{{Key: "_id.shard_id", Value: *token.ShardID}, {Key: "_id.tree_id", Value: bson.D{{Key: "$gt", Value: token.TreeID}}}},
			bson.D{{Key: "_id.shard_id", Value: *token.ShardID}, {Key: "_id.tree_id", Value: token.TreeID}, {Key: "_id.branch_id", Value: bson.D{{Key: "$gt", Value: token.BranchID}}}},
		}}}
	}
	sort := bson.D{{Key: "_id.shard_id", Value: 1}, {Key: "_id.tree_id", Value: 1}, {Key: "_id.branch_id", Value: 1}}
	cursor, err := s.branches.Find(ctx, filter, options.Find().SetSort(sort).SetLimit(int64(req.PageSize)))
	if err != nil {
		return nil, serviceerror.NewUnavailablef("GetAllHistoryTreeBranches: %v", err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	resp := &persistence.InternalGetAllHistoryTreeBranchesResponse{Branches: make([]persistence.InternalHistoryBranchDetail, 0)}
	var last historyBranchKey
	for cursor.Next(ctx) {
		var doc struct {
			ID       historyBranchKey `bson:"_id"`
			Data     []byte           `bson:"data"`
			Encoding string           `bson:"encoding"`
		}
		if err := cursor.Decode(&doc); err != nil {
			return nil, serviceerror.NewUnavailablef("GetAllHistoryTreeBranches: %v", err)
		}
		if len(doc.ID.TreeID) != 16 || len(doc.ID.BranchID) != 16 {
			return nil, serviceerror.NewInternal("invalid history branch identity")
		}
		resp.Branches = append(resp.Branches, persistence.InternalHistoryBranchDetail{TreeID: primitives.UUID(doc.ID.TreeID).String(), BranchID: primitives.UUID(doc.ID.BranchID).String(), Data: doc.Data, Encoding: doc.Encoding})
		last = doc.ID
	}
	if err := cursor.Err(); err != nil {
		return nil, serviceerror.NewUnavailablef("GetAllHistoryTreeBranches: %v", err)
	}
	if len(resp.Branches) == req.PageSize {
		resp.NextPageToken, err = json.Marshal(historyBranchPageToken(last))
		if err != nil {
			return nil, serviceerror.NewInternalf("GetAllHistoryTreeBranches: %v", err)
		}
	}
	return resp, nil
}

func (s *historyRecords) ForkHistoryBranch(ctx context.Context, req *persistence.InternalForkHistoryBranchRequest) error {
	if req == nil || req.ForkBranchInfo == nil || req.TreeInfo == nil {
		return serviceerror.NewInvalidArgument("history branch and tree info are required")
	}
	treeID, err := primitives.ParseUUID(req.ForkBranchInfo.GetTreeId())
	if err != nil {
		return err
	}
	branchID, err := primitives.ParseUUID(req.NewBranchID)
	if err != nil {
		return err
	}
	if len(treeID) == 0 || len(branchID) == 0 {
		return serviceerror.NewInvalidArgument("history tree and branch IDs are required")
	}
	key := historyBranchKey{ShardID: req.ShardID, TreeID: treeID, BranchID: branchID}
	doc := bson.D{{Key: "_id", Value: key}, {Key: "data", Value: req.TreeInfo.GetData()}, {Key: "encoding", Value: req.TreeInfo.GetEncodingType().String()}}
	_, err = s.branches.ReplaceOne(ctx, bson.D{{Key: "_id", Value: key}}, doc, options.Replace().SetUpsert(true))
	if err != nil {
		return serviceerror.NewUnavailablef("ForkHistoryBranch: %v", err)
	}
	return nil
}

func (s *historyRecords) GetHistoryTreeContainingBranch(ctx context.Context, req *persistence.InternalGetHistoryTreeContainingBranchRequest) (*persistence.InternalGetHistoryTreeContainingBranchResponse, error) {
	if req == nil {
		return nil, serviceerror.NewInvalidArgument("history request is required")
	}
	if s.branchUtil == nil {
		return nil, serviceerror.NewUnavailable("history branch serializer is not configured")
	}
	branch, err := s.branchUtil.ParseHistoryBranchInfo(req.BranchToken)
	if err != nil {
		return nil, err
	}
	treeID, err := primitives.ParseUUID(branch.GetTreeId())
	if err != nil {
		return nil, err
	}
	if len(treeID) == 0 {
		return nil, serviceerror.NewInvalidArgument("history tree ID is required")
	}
	filter := bson.D{{Key: "_id.shard_id", Value: req.ShardID}, {Key: "_id.tree_id", Value: []byte(treeID)}}
	cursor, err := s.branches.Find(ctx, filter)
	if err != nil {
		return nil, serviceerror.NewUnavailablef("GetHistoryTreeContainingBranch: %v", err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	resp := &persistence.InternalGetHistoryTreeContainingBranchResponse{TreeInfos: make([]*commonpb.DataBlob, 0)}
	for cursor.Next(ctx) {
		var doc struct {
			Data     []byte `bson:"data"`
			Encoding string `bson:"encoding"`
		}
		if err := cursor.Decode(&doc); err != nil {
			return nil, serviceerror.NewUnavailablef("GetHistoryTreeContainingBranch: %v", err)
		}
		resp.TreeInfos = append(resp.TreeInfos, persistence.NewDataBlob(doc.Data, doc.Encoding))
	}
	if err := cursor.Err(); err != nil {
		return nil, serviceerror.NewUnavailablef("GetHistoryTreeContainingBranch: %v", err)
	}
	return resp, nil
}

func (s *historyRecords) ReadHistoryBranch(ctx context.Context, req *persistence.InternalReadHistoryBranchRequest) (*persistence.InternalReadHistoryBranchResponse, error) {
	if req == nil || req.PageSize <= 0 || req.MinNodeID >= req.MaxNodeID {
		return nil, serviceerror.NewInvalidArgument("valid history range and positive page size are required")
	}
	if s.branchUtil == nil {
		return nil, serviceerror.NewUnavailable("history branch serializer is not configured")
	}
	branch, err := s.branchUtil.ParseHistoryBranchInfo(req.BranchToken)
	if err != nil {
		return nil, err
	}
	treeID, err := primitives.ParseUUID(branch.GetTreeId())
	if err != nil {
		return nil, err
	}
	branchID, err := primitives.ParseUUID(req.BranchID)
	if err != nil {
		return nil, err
	}
	if len(treeID) == 0 || len(branchID) == 0 {
		return nil, serviceerror.NewInvalidArgument("history tree and branch IDs are required")
	}
	filter := bson.D{
		{Key: "_id.shard_id", Value: req.ShardID},
		{Key: "_id.tree_id", Value: []byte(treeID)},
		{Key: "_id.branch_id", Value: []byte(branchID)},
		{Key: "_id.node_id", Value: bson.D{{Key: "$gte", Value: req.MinNodeID}, {Key: "$lt", Value: req.MaxNodeID}}},
	}
	nodeOrder, txnOrder := 1, -1
	if req.ReverseOrder {
		nodeOrder, txnOrder = -1, 1
	}
	if len(req.NextPageToken) > 0 {
		var token struct {
			NodeID        *int64 `json:"node_id"`
			TransactionID *int64 `json:"transaction_id"`
		}
		if err := json.Unmarshal(req.NextPageToken, &token); err != nil || token.NodeID == nil || token.TransactionID == nil || *token.NodeID < req.MinNodeID || *token.NodeID >= req.MaxNodeID {
			return nil, serviceerror.NewInvalidArgument("invalid history page token")
		}
		nodeComparison, txnComparison := "$gt", "$lt"
		if req.ReverseOrder {
			nodeComparison, txnComparison = "$lt", "$gt"
		}
		filter = append(filter, bson.E{Key: "$or", Value: bson.A{
			bson.D{{Key: "_id.node_id", Value: bson.D{{Key: nodeComparison, Value: *token.NodeID}}}},
			bson.D{{Key: "_id.node_id", Value: *token.NodeID}, {Key: "_id.transaction_id", Value: bson.D{{Key: txnComparison, Value: *token.TransactionID}}}},
		}})
	}
	find := options.Find().SetSort(bson.D{{Key: "_id.node_id", Value: nodeOrder}, {Key: "_id.transaction_id", Value: txnOrder}}).SetLimit(int64(req.PageSize))
	if req.MetadataOnly {
		find.SetProjection(bson.D{{Key: "data", Value: 0}, {Key: "encoding", Value: 0}})
	}
	cursor, err := s.nodes.Find(ctx, filter, find)
	if err != nil {
		return nil, serviceerror.NewUnavailablef("ReadHistoryBranch: %v", err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	resp := &persistence.InternalReadHistoryBranchResponse{Nodes: make([]persistence.InternalHistoryNode, 0)}
	var last historyNodeKey
	for cursor.Next(ctx) {
		var doc struct {
			ID                    historyNodeKey `bson:"_id"`
			PreviousTransactionID int64          `bson:"previous_transaction_id"`
			Data                  []byte         `bson:"data"`
			Encoding              string         `bson:"encoding"`
		}
		if err := cursor.Decode(&doc); err != nil {
			return nil, serviceerror.NewUnavailablef("ReadHistoryBranch: %v", err)
		}
		resp.Nodes = append(resp.Nodes, persistence.InternalHistoryNode{NodeID: doc.ID.NodeID, TransactionID: doc.ID.TransactionID, PrevTransactionID: doc.PreviousTransactionID, Events: persistence.NewDataBlob(doc.Data, doc.Encoding)})
		last = doc.ID
	}
	if err := cursor.Err(); err != nil {
		return nil, serviceerror.NewUnavailablef("ReadHistoryBranch: %v", err)
	}
	if len(resp.Nodes) == req.PageSize {
		resp.NextPageToken, err = json.Marshal(historyPageToken{NodeID: last.NodeID, TransactionID: last.TransactionID})
		if err != nil {
			return nil, serviceerror.NewInternalf("ReadHistoryBranch: %v", err)
		}
	}
	return resp, nil
}

func (s *historyRecords) AppendHistoryNodes(ctx context.Context, req *persistence.InternalAppendHistoryNodesRequest) error {
	if req == nil || req.BranchInfo == nil || req.Node.Events == nil || (req.IsNewBranch && req.TreeInfo == nil) {
		return serviceerror.NewInvalidArgument("history branch, events, and new branch tree info are required")
	}
	treeID, err := primitives.ParseUUID(req.BranchInfo.GetTreeId())
	if err != nil {
		return err
	}
	branchID, err := primitives.ParseUUID(req.BranchInfo.GetBranchId())
	if err != nil {
		return err
	}
	if len(treeID) == 0 || len(branchID) == 0 {
		return serviceerror.NewInvalidArgument("history tree and branch IDs are required")
	}
	key := historyNodeKey{ShardID: req.ShardID, TreeID: treeID, BranchID: branchID, NodeID: req.Node.NodeID, TransactionID: req.Node.TransactionID}
	node := bson.D{{Key: "_id", Value: key}, {Key: "previous_transaction_id", Value: req.Node.PrevTransactionID}, {Key: "data", Value: req.Node.Events.GetData()}, {Key: "encoding", Value: req.Node.Events.GetEncodingType().String()}}
	writeNode := func(ctx context.Context) error {
		_, err := s.nodes.ReplaceOne(ctx, bson.D{{Key: "_id", Value: key}}, node, options.Replace().SetUpsert(true))
		return err
	}
	if !req.IsNewBranch {
		err = writeNode(ctx)
	} else {
		session, sessionErr := s.nodes.Database().Client().StartSession()
		if sessionErr != nil {
			return serviceerror.NewUnavailablef("AppendHistoryNodes: %v", sessionErr)
		}
		defer session.EndSession(ctx)
		transactionOptions := options.Transaction().SetReadConcern(readconcern.Snapshot()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
		_, err = session.WithTransaction(ctx, func(tx context.Context) (any, error) {
			if err := writeNode(tx); err != nil {
				return nil, err
			}
			branchKey := historyBranchKey{ShardID: req.ShardID, TreeID: treeID, BranchID: branchID}
			branch := bson.D{{Key: "_id", Value: branchKey}, {Key: "data", Value: req.TreeInfo.GetData()}, {Key: "encoding", Value: req.TreeInfo.GetEncodingType().String()}}
			_, err := s.branches.ReplaceOne(tx, bson.D{{Key: "_id", Value: branchKey}}, branch, options.Replace().SetUpsert(true))
			return nil, err
		}, transactionOptions)
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return &persistence.AppendHistoryTimeoutError{Msg: err.Error()}
	}
	if err != nil {
		return serviceerror.NewUnavailablef("AppendHistoryNodes: %v", err)
	}
	return nil
}

func (s *historyRecords) DeleteHistoryNodes(ctx context.Context, req *persistence.InternalDeleteHistoryNodesRequest) error {
	if req == nil || req.BranchInfo == nil {
		return serviceerror.NewInvalidArgument("history branch is required")
	}
	if req.NodeID < persistence.GetBeginNodeID(req.BranchInfo) {
		return &persistence.InvalidPersistenceRequestError{Msg: "cannot delete from ancestors' nodes"}
	}
	treeID, err := primitives.ParseUUID(req.BranchInfo.GetTreeId())
	if err != nil {
		return err
	}
	branchID, err := primitives.ParseUUID(req.BranchInfo.GetBranchId())
	if err != nil {
		return err
	}
	if len(treeID) == 0 || len(branchID) == 0 {
		return serviceerror.NewInvalidArgument("history tree and branch IDs are required")
	}
	key := historyNodeKey{ShardID: req.ShardID, TreeID: treeID, BranchID: branchID, NodeID: req.NodeID, TransactionID: req.TransactionID}
	_, err = s.nodes.DeleteOne(ctx, bson.D{{Key: "_id", Value: key}})
	if err != nil {
		return serviceerror.NewUnavailablef("DeleteHistoryNodes: %v", err)
	}
	return nil
}
