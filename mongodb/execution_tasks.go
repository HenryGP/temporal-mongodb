package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/service/history/tasks"
)

type historyTaskRecords struct {
	shards *mongo.Collection
	tasks  *mongo.Collection
}

type historyTaskKey struct {
	ShardID       int32 `bson:"shard_id"`
	CategoryID    int   `bson:"category_id"`
	FireTimeNanos int64 `bson:"fire_time_nanos"`
	TaskID        int64 `bson:"task_id"`
}

type historyTaskPageToken struct {
	FireTimeNanos int64 `json:"fire_time_nanos"`
	TaskID        int64 `json:"task_id"`
}

func (s *historyTaskRecords) GetHistoryTasks(ctx context.Context, req *persistence.GetHistoryTasksRequest) (*persistence.InternalGetHistoryTasksResponse, error) {
	if req == nil || req.BatchSize <= 0 {
		return nil, serviceerror.NewInvalidArgument("positive batch size is required")
	}
	categoryType := req.TaskCategory.Type()
	filter := bson.D{{Key: "_id.shard_id", Value: req.ShardID}, {Key: "_id.category_id", Value: req.TaskCategory.ID()}}
	switch categoryType {
	case tasks.CategoryTypeImmediate:
		filter = append(filter, bson.E{Key: "_id.fire_time_nanos", Value: int64(0)}, bson.E{Key: "_id.task_id", Value: bson.D{{Key: "$gte", Value: req.InclusiveMinTaskKey.TaskID}, {Key: "$lt", Value: req.ExclusiveMaxTaskKey.TaskID}}})
	case tasks.CategoryTypeScheduled:
		filter = append(filter, bson.E{Key: "_id.fire_time_nanos", Value: bson.D{{Key: "$gte", Value: req.InclusiveMinTaskKey.FireTime.UnixNano()}, {Key: "$lt", Value: req.ExclusiveMaxTaskKey.FireTime.UnixNano()}}})
	default:
		return nil, serviceerror.NewInternalf("unknown task category type: %v", req.TaskCategory)
	}
	if len(req.NextPageToken) > 0 {
		var token struct {
			FireTimeNanos *int64 `json:"fire_time_nanos"`
			TaskID        *int64 `json:"task_id"`
		}
		if err := json.Unmarshal(req.NextPageToken, &token); err != nil || token.FireTimeNanos == nil || token.TaskID == nil {
			return nil, serviceerror.NewInvalidArgument("invalid history task page token")
		}
		if categoryType == tasks.CategoryTypeImmediate {
			if *token.FireTimeNanos != 0 || *token.TaskID < req.InclusiveMinTaskKey.TaskID || *token.TaskID >= req.ExclusiveMaxTaskKey.TaskID {
				return nil, serviceerror.NewInvalidArgument("invalid history task page token")
			}
			filter = append(filter, bson.E{Key: "$and", Value: bson.A{bson.D{{Key: "_id.task_id", Value: bson.D{{Key: "$gt", Value: *token.TaskID}}}}}})
		} else {
			if *token.FireTimeNanos < req.InclusiveMinTaskKey.FireTime.UnixNano() || *token.FireTimeNanos >= req.ExclusiveMaxTaskKey.FireTime.UnixNano() {
				return nil, serviceerror.NewInvalidArgument("invalid history task page token")
			}
			filter = append(filter, bson.E{Key: "$or", Value: bson.A{
				bson.D{{Key: "_id.fire_time_nanos", Value: bson.D{{Key: "$gt", Value: *token.FireTimeNanos}}}},
				bson.D{{Key: "_id.fire_time_nanos", Value: *token.FireTimeNanos}, {Key: "_id.task_id", Value: bson.D{{Key: "$gt", Value: *token.TaskID}}}},
			}})
		}
	}
	find := options.Find().SetSort(bson.D{{Key: "_id.fire_time_nanos", Value: 1}, {Key: "_id.task_id", Value: 1}}).SetLimit(int64(req.BatchSize))
	cursor, err := s.tasks.Find(ctx, filter, find)
	if err != nil {
		return nil, serviceerror.NewUnavailablef("GetHistoryTasks: %v", err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	resp := &persistence.InternalGetHistoryTasksResponse{Tasks: make([]persistence.InternalHistoryTask, 0)}
	var last historyTaskKey
	for cursor.Next(ctx) {
		var doc struct {
			ID       historyTaskKey `bson:"_id"`
			Data     []byte         `bson:"data"`
			Encoding string         `bson:"encoding"`
		}
		if err := cursor.Decode(&doc); err != nil {
			return nil, serviceerror.NewUnavailablef("GetHistoryTasks: %v", err)
		}
		key := tasks.NewImmediateKey(doc.ID.TaskID)
		if categoryType == tasks.CategoryTypeScheduled {
			key = tasks.NewKey(time.Unix(0, doc.ID.FireTimeNanos).UTC(), doc.ID.TaskID)
		}
		resp.Tasks = append(resp.Tasks, persistence.InternalHistoryTask{Key: key, Blob: persistence.NewDataBlob(doc.Data, doc.Encoding)})
		last = doc.ID
	}
	if err := cursor.Err(); err != nil {
		return nil, serviceerror.NewUnavailablef("GetHistoryTasks: %v", err)
	}
	if len(resp.Tasks) == req.BatchSize {
		resp.NextPageToken, err = json.Marshal(historyTaskPageToken{FireTimeNanos: last.FireTimeNanos, TaskID: last.TaskID})
		if err != nil {
			return nil, serviceerror.NewInternalf("GetHistoryTasks: %v", err)
		}
	}
	return resp, nil
}

func (s *historyTaskRecords) CompleteHistoryTask(ctx context.Context, req *persistence.CompleteHistoryTaskRequest) error {
	if req == nil {
		return serviceerror.NewInvalidArgument("history task request is required")
	}
	if req.BestEffort {
		return nil
	}
	fireTime := int64(0)
	switch req.TaskCategory.Type() {
	case tasks.CategoryTypeImmediate:
	case tasks.CategoryTypeScheduled:
		fireTime = req.TaskKey.FireTime.UnixNano()
	default:
		return serviceerror.NewInternalf("unknown task category type: %v", req.TaskCategory)
	}
	key := historyTaskKey{ShardID: req.ShardID, CategoryID: req.TaskCategory.ID(), FireTimeNanos: fireTime, TaskID: req.TaskKey.TaskID}
	if _, err := s.tasks.DeleteOne(ctx, bson.D{{Key: "_id", Value: key}}); err != nil {
		return serviceerror.NewUnavailablef("CompleteHistoryTask: %v", err)
	}
	return nil
}

func (s *historyTaskRecords) RangeCompleteHistoryTasks(ctx context.Context, req *persistence.RangeCompleteHistoryTasksRequest) error {
	if req == nil {
		return serviceerror.NewInvalidArgument("history task request is required")
	}
	filter := bson.D{{Key: "_id.shard_id", Value: req.ShardID}, {Key: "_id.category_id", Value: req.TaskCategory.ID()}}
	switch req.TaskCategory.Type() {
	case tasks.CategoryTypeImmediate:
		filter = append(filter, bson.E{Key: "_id.fire_time_nanos", Value: int64(0)}, bson.E{Key: "_id.task_id", Value: bson.D{{Key: "$gte", Value: req.InclusiveMinTaskKey.TaskID}, {Key: "$lt", Value: req.ExclusiveMaxTaskKey.TaskID}}})
	case tasks.CategoryTypeScheduled:
		filter = append(filter, bson.E{Key: "_id.fire_time_nanos", Value: bson.D{{Key: "$gte", Value: req.InclusiveMinTaskKey.FireTime.UnixNano()}, {Key: "$lt", Value: req.ExclusiveMaxTaskKey.FireTime.UnixNano()}}})
	default:
		return serviceerror.NewInternalf("unknown task category type: %v", req.TaskCategory)
	}
	if _, err := s.tasks.DeleteMany(ctx, filter); err != nil {
		return serviceerror.NewUnavailablef("RangeCompleteHistoryTasks: %v", err)
	}
	return nil
}

// withShardWrite obtains a write conflict on the shard document so ownership
// changes cannot commit between the range check and the guarded writes.
func (s *historyTaskRecords) withShardWrite(ctx context.Context, shardID int32, rangeID int64, write func(context.Context) error) error {
	session, err := s.shards.Database().Client().StartSession()
	if err != nil {
		return serviceerror.NewUnavailablef("start shard transaction: %v", err)
	}
	defer session.EndSession(ctx)
	txOptions := options.Transaction().SetReadConcern(readconcern.Snapshot()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	_, err = session.WithTransaction(ctx, func(tx context.Context) (any, error) {
		filter := bson.D{{Key: "_id", Value: shardID}, {Key: "range_id", Value: rangeID}}
		result, err := s.shards.UpdateOne(tx, filter, bson.D{{Key: "$inc", Value: bson.D{{Key: "write_fence", Value: int64(1)}}}})
		if err != nil {
			return nil, err
		}
		if result.MatchedCount == 0 {
			var shard shardDocument
			if err := s.shards.FindOne(tx, bson.D{{Key: "_id", Value: shardID}}).Decode(&shard); err != nil {
				if errors.Is(err, mongo.ErrNoDocuments) {
					return nil, serviceerror.NewUnavailablef("shard %v does not exist", shardID)
				}
				return nil, err
			}
			return nil, &persistence.ShardOwnershipLostError{ShardID: shardID, Msg: fmt.Sprintf("shard range ID %v does not match expected %v", shard.RangeID, rangeID)}
		}
		return nil, write(tx)
	}, txOptions)
	return err
}

func (s *historyTaskRecords) AddHistoryTasks(ctx context.Context, req *persistence.InternalAddHistoryTasksRequest) error {
	if req == nil {
		return serviceerror.NewInvalidArgument("history tasks request is required")
	}
	err := s.withShardWrite(ctx, req.ShardID, req.RangeID, func(tx context.Context) error {
		return s.insertHistoryTasks(tx, req.ShardID, req.Tasks)
	})
	if err == nil {
		return nil
	}
	if _, ok := errors.AsType[*persistence.ShardOwnershipLostError](err); ok {
		return err
	}
	if _, ok := errors.AsType[*serviceerror.InvalidArgument](err); ok {
		return err
	}
	if _, ok := errors.AsType[*serviceerror.Internal](err); ok {
		return err
	}
	return serviceerror.NewUnavailablef("AddHistoryTasks: %v", err)
}

// insertHistoryTasks writes tasks using the caller's transaction.
func (s *historyTaskRecords) insertHistoryTasks(ctx context.Context, shardID int32, groups map[tasks.Category][]persistence.InternalHistoryTask) error {
	for category, group := range groups {
		if category.Type() != tasks.CategoryTypeImmediate && category.Type() != tasks.CategoryTypeScheduled {
			return serviceerror.NewInternalf("unknown task category type: %v", category)
		}
		for _, task := range group {
			if task.Blob == nil {
				return serviceerror.NewInvalidArgument("history task data is required")
			}
			if err := tasks.ValidateKey(task.Key); err != nil {
				return serviceerror.NewInvalidArgument(err.Error())
			}
			fireTime := int64(0)
			if category.Type() == tasks.CategoryTypeScheduled {
				fireTime = task.Key.FireTime.UnixNano()
			}
			key := historyTaskKey{ShardID: shardID, CategoryID: category.ID(), FireTimeNanos: fireTime, TaskID: task.Key.TaskID}
			doc := bson.D{{Key: "_id", Value: key}, {Key: "data", Value: task.Blob.GetData()}, {Key: "encoding", Value: task.Blob.GetEncodingType().String()}}
			if _, err := s.tasks.InsertOne(ctx, doc); err != nil {
				return err
			}
		}
	}
	return nil
}
