package mongodb

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/primitives"
)

// historyRecords holds the history operations being developed for the execution store.
type historyRecords struct {
	nodes    *mongo.Collection
	branches *mongo.Collection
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
