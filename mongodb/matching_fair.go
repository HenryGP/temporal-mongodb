package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"math"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
)

type fairTaskKey struct {
	Queue    matchingQueueKey `bson:"queue"`
	Subqueue int              `bson:"subqueue"`
	Pass     int64            `bson:"pass"`
	ID       int64            `bson:"id"`
}

type fairTaskDocument struct {
	ID       fairTaskKey `bson:"_id"`
	Data     []byte      `bson:"data"`
	Encoding string      `bson:"encoding"`
}

type fairMatchingRecords struct{ *matchingQueueRecords }

func (s *fairMatchingRecords) CreateTasks(ctx context.Context, req *persistence.InternalCreateTasksRequest) (*persistence.CreateTasksResponse, error) {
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
			docs = append(docs, fairTaskDocument{ID: fairTaskKey{Queue: key, Subqueue: task.Subqueue, Pass: task.TaskPass, ID: task.TaskId}, Data: task.Task.GetData(), Encoding: task.Task.GetEncodingType().String()})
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

func (s *fairMatchingRecords) GetTasks(ctx context.Context, req *persistence.GetTasksRequest) (*persistence.InternalGetTasksResponse, error) {
	if req == nil || req.PageSize <= 0 {
		return nil, serviceerror.NewInvalidArgument("positive page size is required")
	}
	if req.InclusiveMinPass < 1 || req.ExclusiveMaxTaskID != math.MaxInt64 {
		return nil, serviceerror.NewInternal("invalid fair task read range")
	}
	key, err := matchingQueueID(req.NamespaceID, req.TaskQueue, req.TaskType)
	if err != nil {
		return nil, err
	}
	pass, id := req.InclusiveMinPass, req.InclusiveMinTaskID
	if len(req.NextPageToken) > 0 {
		var token struct {
			Pass int64 `json:"pass"`
			ID   int64 `json:"id"`
		}
		if err := json.Unmarshal(req.NextPageToken, &token); err != nil || token.Pass < 1 {
			return nil, serviceerror.NewInvalidArgument("invalid fair task page token")
		}
		pass, id = token.Pass, token.ID
	}
	filter := bson.D{{Key: "_id.queue", Value: key}, {Key: "_id.subqueue", Value: req.Subqueue}, {Key: "$or", Value: bson.A{bson.D{{Key: "_id.pass", Value: bson.D{{Key: "$gt", Value: pass}}}}, bson.D{{Key: "_id.pass", Value: pass}, {Key: "_id.id", Value: bson.D{{Key: "$gte", Value: id}}}}}}}
	cursor, err := s.tasks.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id.pass", Value: 1}, {Key: "_id.id", Value: 1}}).SetLimit(int64(req.PageSize)))
	if err != nil {
		return nil, serviceerror.NewUnavailablef("GetTasks: %v", err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	resp := &persistence.InternalGetTasksResponse{Tasks: make([]*commonpb.DataBlob, 0)}
	var last fairTaskKey
	for cursor.Next(ctx) {
		var doc fairTaskDocument
		if err := cursor.Decode(&doc); err != nil {
			return nil, serviceerror.NewUnavailablef("GetTasks: %v", err)
		}
		resp.Tasks = append(resp.Tasks, persistence.NewDataBlob(doc.Data, doc.Encoding))
		last = doc.ID
	}
	if err := cursor.Err(); err != nil {
		return nil, serviceerror.NewUnavailablef("GetTasks: %v", err)
	}
	if len(resp.Tasks) == req.PageSize {
		nextPass, nextID := last.Pass, last.ID+1
		if last.ID == math.MaxInt64 {
			if last.Pass == math.MaxInt64 {
				return resp, nil
			}
			nextPass, nextID = last.Pass+1, math.MinInt64
		}
		resp.NextPageToken, err = json.Marshal(struct {
			Pass int64 `json:"pass"`
			ID   int64 `json:"id"`
		}{nextPass, nextID})
		if err != nil {
			return nil, serviceerror.NewInternal(err.Error())
		}
	}
	return resp, nil
}

func (s *fairMatchingRecords) CompleteTasksLessThan(ctx context.Context, req *persistence.CompleteTasksLessThanRequest) (int, error) {
	if req == nil || req.Limit <= 0 {
		return 0, serviceerror.NewInvalidArgument("positive task limit is required")
	}
	if req.ExclusiveMaxPass < 1 {
		return 0, serviceerror.NewInternal("invalid fair task completion range")
	}
	key, err := matchingQueueID(req.NamespaceID, req.TaskQueueName, req.TaskType)
	if err != nil {
		return 0, err
	}
	filter := bson.D{{Key: "_id.queue", Value: key}, {Key: "_id.subqueue", Value: req.Subqueue}, {Key: "$or", Value: bson.A{bson.D{{Key: "_id.pass", Value: bson.D{{Key: "$lt", Value: req.ExclusiveMaxPass}}}}, bson.D{{Key: "_id.pass", Value: req.ExclusiveMaxPass}, {Key: "_id.id", Value: bson.D{{Key: "$lt", Value: req.ExclusiveMaxTaskID}}}}}}}
	session, err := s.queues.Database().Client().StartSession()
	if err != nil {
		return 0, serviceerror.NewUnavailablef("CompleteTasksLessThan: %v", err)
	}
	defer session.EndSession(ctx)
	var deleted int64
	opts := options.Transaction().SetReadConcern(readconcern.Snapshot()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	_, err = session.WithTransaction(ctx, func(tx context.Context) (any, error) {
		if req.ConditionRangeID != 0 {
			result, err := s.queues.UpdateOne(tx, bson.D{{Key: "_id", Value: key}, {Key: "range_id", Value: req.ConditionRangeID}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "write_fence", Value: int64(1)}}}})
			if err != nil {
				return nil, err
			}
			if result.MatchedCount != 1 {
				return nil, &persistence.ConditionFailedError{Msg: "task queue missing or range ID mismatch"}
			}
		}
		cursor, err := s.tasks.Find(tx, filter, options.Find().SetSort(bson.D{{Key: "_id.pass", Value: 1}, {Key: "_id.id", Value: 1}}).SetLimit(int64(req.Limit)))
		if err != nil {
			return nil, err
		}
		var docs []fairTaskDocument
		if err := cursor.All(tx, &docs); err != nil {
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
		if _, ok := errors.AsType[*persistence.ConditionFailedError](err); ok {
			return 0, err
		}
		return 0, serviceerror.NewUnavailablef("CompleteTasksLessThan: %v", err)
	}
	return int(deleted), nil
}
