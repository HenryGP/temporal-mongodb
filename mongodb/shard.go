package mongodb

import (
	"context"
	"errors"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
)

type shardStore struct {
	collection  *mongo.Collection
	clusterName string
}

type shardDocument struct {
	ID       int32  `bson:"_id"`
	RangeID  int64  `bson:"range_id"`
	Data     []byte `bson:"data"`
	Encoding string `bson:"encoding"`
}

var _ persistence.ShardStore = (*shardStore)(nil)

func (*shardStore) Close()                   {}
func (*shardStore) GetName() string          { return "mongodb" }
func (s *shardStore) GetClusterName() string { return s.clusterName }

func (s *shardStore) GetOrCreateShard(ctx context.Context, req *persistence.InternalGetOrCreateShardRequest) (*persistence.InternalGetOrCreateShardResponse, error) {
	var doc shardDocument
	err := s.collection.FindOne(ctx, bson.D{{Key: "_id", Value: req.ShardID}}).Decode(&doc)
	if err == nil {
		return &persistence.InternalGetOrCreateShardResponse{ShardInfo: persistence.NewDataBlob(doc.Data, doc.Encoding)}, nil
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return nil, serviceerror.NewUnavailablef("GetOrCreateShard: failed to read shard %v: %v", req.ShardID, err)
	}
	if req.CreateShardInfo == nil {
		return nil, serviceerror.NewNotFoundf("GetOrCreateShard: shard %v not found", req.ShardID)
	}
	rangeID, blob, err := req.CreateShardInfo()
	if err != nil {
		return nil, serviceerror.NewUnavailablef("GetOrCreateShard: failed to encode shard %v: %v", req.ShardID, err)
	}
	if blob == nil {
		return nil, serviceerror.NewUnavailable("GetOrCreateShard: shard info is nil")
	}
	_, err = s.collection.InsertOne(ctx, shardDocument{ID: req.ShardID, RangeID: rangeID, Data: blob.Data, Encoding: blob.EncodingType.String()})
	if mongo.IsDuplicateKeyError(err) {
		return s.GetOrCreateShard(ctx, &persistence.InternalGetOrCreateShardRequest{ShardID: req.ShardID})
	}
	if err != nil {
		return nil, serviceerror.NewUnavailablef("GetOrCreateShard: failed to create shard %v: %v", req.ShardID, err)
	}
	return &persistence.InternalGetOrCreateShardResponse{ShardInfo: blob}, nil
}

func (s *shardStore) UpdateShard(ctx context.Context, req *persistence.InternalUpdateShardRequest) error {
	if req.ShardInfo == nil {
		return serviceerror.NewInvalidArgument("UpdateShard: shard info is nil")
	}
	filter := bson.D{{Key: "_id", Value: req.ShardID}, {Key: "range_id", Value: req.PreviousRangeID}}
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "range_id", Value: req.RangeID}, {Key: "data", Value: req.ShardInfo.Data}, {Key: "encoding", Value: req.ShardInfo.EncodingType.String()}}}}
	result, err := s.collection.UpdateOne(ctx, filter, update)
	if err != nil {
		return serviceerror.NewUnavailablef("UpdateShard: failed to update shard %v: %v", req.ShardID, err)
	}
	if result.MatchedCount == 0 {
		if err := s.checkOwnership(ctx, req.ShardID, req.PreviousRangeID); err != nil {
			return err
		}
		return serviceerror.NewUnavailable("UpdateShard: ownership changed during update")
	}
	return nil
}

func (s *shardStore) AssertShardOwnership(ctx context.Context, req *persistence.AssertShardOwnershipRequest) error {
	return s.checkOwnership(ctx, req.ShardID, req.RangeID)
}

func (s *shardStore) checkOwnership(ctx context.Context, shardID int32, rangeID int64) error {
	var doc shardDocument
	err := s.collection.FindOne(ctx, bson.D{{Key: "_id", Value: shardID}}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return serviceerror.NewUnavailablef("shard %v does not exist", shardID)
	}
	if err != nil {
		return serviceerror.NewUnavailablef("failed to read shard %v: %v", shardID, err)
	}
	if doc.RangeID != rangeID {
		return &persistence.ShardOwnershipLostError{ShardID: shardID, Msg: fmt.Sprintf("shard range ID %v does not match expected %v", doc.RangeID, rangeID)}
	}
	return nil
}
