package mongodb

import (
	"context"
	"encoding/json"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
)

//nolint:unused // Used by the matching store under development.
type matchingTaskKey struct {
	Queue    matchingQueueKey `bson:"queue"`
	Subqueue int              `bson:"subqueue"`
	ID       int64            `bson:"id"`
}

//nolint:unused // Used by the matching store under development.
type matchingTaskDocument struct {
	ID       matchingTaskKey `bson:"_id"`
	Data     []byte          `bson:"data"`
	Encoding string          `bson:"encoding"`
}

//nolint:unused // The matching store is not yet exposed by the factory.
func (s *matchingQueueRecords) CreateTasks(ctx context.Context, req *persistence.InternalCreateTasksRequest) (*persistence.CreateTasksResponse, error) {
	if req == nil {
		return nil, serviceerror.NewInvalidArgument("task request is required")
	}
	key, err := matchingQueueID(req.NamespaceID, req.TaskQueue, req.TaskType)
	if err != nil {
		return nil, err
	}
	session, err := s.queues.Database().Client().StartSession()
	if err != nil {
		return nil, serviceerror.NewUnavailablef("CreateTasks: %v", err)
	}
	defer session.EndSession(ctx)
	opts := options.Transaction().SetReadConcern(readconcern.Snapshot()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	_, err = session.WithTransaction(ctx, func(tx context.Context) (any, error) {
		result, err := s.queues.UpdateOne(tx, bson.D{{Key: "_id", Value: key}, {Key: "range_id", Value: req.RangeID}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "write_fence", Value: int64(1)}}}})
		if err != nil {
			return nil, err
		}
		if result.MatchedCount != 1 {
			return nil, &persistence.ConditionFailedError{Msg: "task queue missing or range ID mismatch"}
		}
		docs := make([]any, 0, len(req.Tasks))
		for _, task := range req.Tasks {
			if task == nil || task.Task == nil {
				return nil, serviceerror.NewInvalidArgument("task data is required")
			}
			if task.TaskPass != 0 {
				return nil, serviceerror.NewInvalidArgument("fair task pass is not supported")
			}
			docs = append(docs, matchingTaskDocument{ID: matchingTaskKey{Queue: key, Subqueue: task.Subqueue, ID: task.TaskId}, Data: task.Task.GetData(), Encoding: task.Task.GetEncodingType().String()})
		}
		if len(docs) > 0 {
			_, err = s.tasks.InsertMany(tx, docs)
			if err != nil {
				return nil, err
			}
		}
		return nil, nil
	}, opts)
	if err != nil {
		if _, ok := errors.AsType[*persistence.ConditionFailedError](err); ok {
			return nil, err
		}
		if _, ok := errors.AsType[*serviceerror.InvalidArgument](err); ok {
			return nil, err
		}
		return nil, serviceerror.NewUnavailablef("CreateTasks: %v", err)
	}
	return &persistence.CreateTasksResponse{UpdatedMetadata: false}, nil
}

//nolint:unused // The matching store is not yet exposed by the factory.
func (s *matchingQueueRecords) GetTasks(ctx context.Context, req *persistence.GetTasksRequest) (*persistence.InternalGetTasksResponse, error) {
	if req == nil || req.PageSize <= 0 {
		return nil, serviceerror.NewInvalidArgument("positive page size is required")
	}
	if req.InclusiveMinPass != 0 {
		return nil, serviceerror.NewInternal("fair task pass is not supported")
	}
	key, err := matchingQueueID(req.NamespaceID, req.TaskQueue, req.TaskType)
	if err != nil {
		return nil, err
	}
	minID := req.InclusiveMinTaskID
	if len(req.NextPageToken) > 0 {
		var token struct {
			ID *int64 `json:"id"`
		}
		if err := json.Unmarshal(req.NextPageToken, &token); err != nil || token.ID == nil || *token.ID < minID || *token.ID >= req.ExclusiveMaxTaskID {
			return nil, serviceerror.NewInvalidArgument("invalid task page token")
		}
		minID = *token.ID
	}
	filter := bson.D{{Key: "_id.queue", Value: key}, {Key: "_id.subqueue", Value: req.Subqueue}, {Key: "_id.id", Value: bson.D{{Key: "$gte", Value: minID}, {Key: "$lt", Value: req.ExclusiveMaxTaskID}}}}
	cursor, err := s.tasks.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id.id", Value: 1}}).SetLimit(int64(req.PageSize)))
	if err != nil {
		return nil, serviceerror.NewUnavailablef("GetTasks: %v", err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	resp := &persistence.InternalGetTasksResponse{Tasks: make([]*commonpb.DataBlob, 0)}
	var last int64
	for cursor.Next(ctx) {
		var doc matchingTaskDocument
		if err := cursor.Decode(&doc); err != nil {
			return nil, serviceerror.NewUnavailablef("GetTasks: %v", err)
		}
		resp.Tasks = append(resp.Tasks, persistence.NewDataBlob(doc.Data, doc.Encoding))
		last = doc.ID.ID
	}
	if err := cursor.Err(); err != nil {
		return nil, serviceerror.NewUnavailablef("GetTasks: %v", err)
	}
	if len(resp.Tasks) == req.PageSize && last < req.ExclusiveMaxTaskID-1 {
		next := last + 1
		resp.NextPageToken, err = json.Marshal(struct {
			ID int64 `json:"id"`
		}{next})
		if err != nil {
			return nil, serviceerror.NewInternal(err.Error())
		}
	}
	return resp, nil
}

//nolint:unused // The matching store is not yet exposed by the factory.
func (s *matchingQueueRecords) CompleteTasksLessThan(ctx context.Context, req *persistence.CompleteTasksLessThanRequest) (int, error) {
	if req == nil || req.Limit <= 0 {
		return 0, serviceerror.NewInvalidArgument("positive task limit is required")
	}
	if req.ExclusiveMaxPass != 0 || req.ConditionRangeID != 0 {
		return 0, serviceerror.NewInternal("fair task conditions are not supported")
	}
	key, err := matchingQueueID(req.NamespaceID, req.TaskQueueName, req.TaskType)
	if err != nil {
		return 0, err
	}
	filter := bson.D{{Key: "_id.queue", Value: key}, {Key: "_id.subqueue", Value: req.Subqueue}, {Key: "_id.id", Value: bson.D{{Key: "$lt", Value: req.ExclusiveMaxTaskID}}}}
	session, err := s.queues.Database().Client().StartSession()
	if err != nil {
		return 0, serviceerror.NewUnavailablef("CompleteTasksLessThan: %v", err)
	}
	defer session.EndSession(ctx)
	var deleted int64
	opts := options.Transaction().SetReadConcern(readconcern.Snapshot()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	_, err = session.WithTransaction(ctx, func(tx context.Context) (any, error) {
		cursor, err := s.tasks.Find(tx, filter, options.Find().SetSort(bson.D{{Key: "_id.id", Value: 1}}).SetLimit(int64(req.Limit)))
		if err != nil {
			return nil, err
		}
		var docs []matchingTaskDocument
		err = cursor.All(tx, &docs)
		if err != nil {
			return nil, err
		}
		ids := make(bson.A, 0, len(docs))
		for _, doc := range docs {
			ids = append(ids, doc.ID)
		}
		deleted = 0
		if len(ids) == 0 {
			return nil, nil
		}
		result, err := s.tasks.DeleteMany(tx, bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}})
		if err != nil {
			return nil, err
		}
		deleted = result.DeletedCount
		return nil, nil
	}, opts)
	if err != nil {
		return 0, serviceerror.NewUnavailablef("CompleteTasksLessThan: %v", err)
	}
	return int(deleted), nil
}
