package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"math"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/service/history/tasks"
)

type replicationDLQKey struct {
	ShardID int32  `bson:"shard_id"`
	Source  string `bson:"source"`
	TaskID  int64  `bson:"task_id"`
}
type replicationDLQDocument struct {
	ID   replicationDLQKey `bson:"_id"`
	Data *storedBlob       `bson:"data"`
}

func (s *executionRecords) PutReplicationTaskToDLQ(ctx context.Context, req *persistence.PutReplicationTaskToDLQRequest) error {
	if req == nil || req.TaskInfo == nil || req.SourceClusterName == "" {
		return serviceerror.NewInvalidArgument("replication task and source cluster are required")
	}
	blob, err := serialization.NewSerializer().ReplicationTaskInfoToBlob(req.TaskInfo)
	if err != nil {
		return err
	}
	_, err = s.replicationDLQ.InsertOne(ctx, replicationDLQDocument{ID: replicationDLQKey{ShardID: req.ShardID, Source: req.SourceClusterName, TaskID: req.TaskInfo.GetTaskId()}, Data: toStoredBlob(blob)})
	if err != nil && !mongo.IsDuplicateKeyError(err) {
		return serviceerror.NewUnavailablef("PutReplicationTaskToDLQ: %v", err)
	}
	return nil
}

func (s *executionRecords) GetReplicationTasksFromDLQ(ctx context.Context, req *persistence.GetReplicationTasksFromDLQRequest) (*persistence.InternalGetReplicationTasksFromDLQResponse, error) {
	if req == nil || req.BatchSize <= 0 || req.SourceClusterName == "" {
		return nil, serviceerror.NewInvalidArgument("source cluster and positive batch size are required")
	}
	min, max := req.InclusiveMinTaskKey.TaskID, req.ExclusiveMaxTaskKey.TaskID
	bounds := bson.D{{Key: "$gte", Value: min}, {Key: "$lt", Value: max}}
	if len(req.NextPageToken) > 0 {
		var token struct {
			TaskID *int64 `json:"task_id"`
		}
		if err := json.Unmarshal(req.NextPageToken, &token); err != nil || token.TaskID == nil || *token.TaskID < min || *token.TaskID >= max {
			return nil, serviceerror.NewInvalidArgument("invalid replication DLQ page token")
		}
		bounds = append(bounds, bson.E{Key: "$gt", Value: *token.TaskID})
	}
	filter := bson.D{{Key: "_id.shard_id", Value: req.ShardID}, {Key: "_id.source", Value: req.SourceClusterName}, {Key: "_id.task_id", Value: bounds}}
	cursor, err := s.replicationDLQ.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id.task_id", Value: 1}}).SetLimit(int64(req.BatchSize)))
	if err != nil {
		return nil, serviceerror.NewUnavailablef("GetReplicationTasksFromDLQ: %v", err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	result := &persistence.InternalGetReplicationTasksFromDLQResponse{}
	var last int64
	for cursor.Next(ctx) {
		var doc replicationDLQDocument
		if err := cursor.Decode(&doc); err != nil {
			return nil, serviceerror.NewUnavailablef("GetReplicationTasksFromDLQ: %v", err)
		}
		last = doc.ID.TaskID
		result.Tasks = append(result.Tasks, persistence.InternalHistoryTask{Key: tasks.NewImmediateKey(last), Blob: doc.Data.blob()})
	}
	if err := cursor.Err(); err != nil {
		return nil, serviceerror.NewUnavailablef("GetReplicationTasksFromDLQ: %v", err)
	}
	if len(result.Tasks) == req.BatchSize {
		result.NextPageToken, err = json.Marshal(struct {
			TaskID int64 `json:"task_id"`
		}{last})
		if err != nil {
			return nil, serviceerror.NewInternalf("GetReplicationTasksFromDLQ: %v", err)
		}
	}
	return result, nil
}

func (s *executionRecords) DeleteReplicationTaskFromDLQ(ctx context.Context, req *persistence.DeleteReplicationTaskFromDLQRequest) error {
	if req == nil || req.SourceClusterName == "" {
		return serviceerror.NewInvalidArgument("source cluster is required")
	}
	_, err := s.replicationDLQ.DeleteOne(ctx, bson.D{{Key: "_id", Value: replicationDLQKey{ShardID: req.ShardID, Source: req.SourceClusterName, TaskID: req.TaskKey.TaskID}}})
	if err != nil {
		return serviceerror.NewUnavailablef("DeleteReplicationTaskFromDLQ: %v", err)
	}
	return nil
}

func (s *executionRecords) RangeDeleteReplicationTaskFromDLQ(ctx context.Context, req *persistence.RangeDeleteReplicationTaskFromDLQRequest) error {
	if req == nil || req.SourceClusterName == "" {
		return serviceerror.NewInvalidArgument("source cluster is required")
	}
	_, err := s.replicationDLQ.DeleteMany(ctx, bson.D{{Key: "_id.shard_id", Value: req.ShardID}, {Key: "_id.source", Value: req.SourceClusterName}, {Key: "_id.task_id", Value: bson.D{{Key: "$gte", Value: req.InclusiveMinTaskKey.TaskID}, {Key: "$lt", Value: req.ExclusiveMaxTaskKey.TaskID}}}})
	if err != nil {
		return serviceerror.NewUnavailablef("RangeDeleteReplicationTaskFromDLQ: %v", err)
	}
	return nil
}

func (s *executionRecords) IsReplicationDLQEmpty(ctx context.Context, req *persistence.GetReplicationTasksFromDLQRequest) (bool, error) {
	if req == nil || req.SourceClusterName == "" {
		return false, serviceerror.NewInvalidArgument("source cluster is required")
	}
	err := s.replicationDLQ.FindOne(ctx, bson.D{{Key: "_id.shard_id", Value: req.ShardID}, {Key: "_id.source", Value: req.SourceClusterName}, {Key: "_id.task_id", Value: bson.D{{Key: "$gte", Value: req.InclusiveMinTaskKey.TaskID}, {Key: "$lt", Value: int64(math.MaxInt64)}}}}).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return true, nil
	}
	if err != nil {
		return false, serviceerror.NewUnavailablef("IsReplicationDLQEmpty: %v", err)
	}
	return false, nil
}
