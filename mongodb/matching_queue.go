package mongodb

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/primitives"
)

//nolint:unused // Used by the matching store under development.
type matchingQueueKey struct {
	NamespaceID string                `bson:"namespace_id"`
	Name        string                `bson:"name"`
	Type        enumspb.TaskQueueType `bson:"type"`
}

//nolint:unused // Used by the matching store under development.
type matchingQueueDocument struct {
	ID       matchingQueueKey `bson:"_id"`
	RangeID  int64            `bson:"range_id"`
	Data     []byte           `bson:"data"`
	Encoding string           `bson:"encoding"`
}

//nolint:unused // Used by the matching store under development.
type matchingQueueRecords struct{ queues, tasks, userData *mongo.Collection }

//nolint:unused // Used by the matching store under development.
func matchingQueueID(namespace, name string, kind enumspb.TaskQueueType) (matchingQueueKey, error) {
	id, err := primitives.ParseUUID(namespace)
	if err != nil {
		return matchingQueueKey{}, serviceerror.NewInternal(err.Error())
	}
	return matchingQueueKey{NamespaceID: primitives.UUIDString(id), Name: name, Type: kind}, nil
}

//nolint:unused // The matching store is not yet exposed by the factory.
func (s *matchingQueueRecords) CreateTaskQueue(ctx context.Context, req *persistence.InternalCreateTaskQueueRequest) error {
	if req == nil || req.TaskQueueInfo == nil {
		return serviceerror.NewInvalidArgument("task queue information is required")
	}
	key, err := matchingQueueID(req.NamespaceID, req.TaskQueue, req.TaskType)
	if err != nil {
		return err
	}
	_, err = s.queues.InsertOne(ctx, matchingQueueDocument{ID: key, RangeID: req.RangeID, Data: req.TaskQueueInfo.GetData(), Encoding: req.TaskQueueInfo.GetEncodingType().String()})
	if mongo.IsDuplicateKeyError(err) {
		return &persistence.ConditionFailedError{Msg: "task queue already exists"}
	}
	if err != nil {
		return serviceerror.NewUnavailablef("CreateTaskQueue: %v", err)
	}
	return nil
}

//nolint:unused // The matching store is not yet exposed by the factory.
func (s *matchingQueueRecords) GetTaskQueue(ctx context.Context, req *persistence.InternalGetTaskQueueRequest) (*persistence.InternalGetTaskQueueResponse, error) {
	if req == nil {
		return nil, serviceerror.NewInvalidArgument("task queue request is required")
	}
	key, err := matchingQueueID(req.NamespaceID, req.TaskQueue, req.TaskType)
	if err != nil {
		return nil, err
	}
	var doc matchingQueueDocument
	err = s.queues.FindOne(ctx, bson.D{{Key: "_id", Value: key}}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, serviceerror.NewNotFound("task queue not found")
	}
	if err != nil {
		return nil, serviceerror.NewUnavailablef("GetTaskQueue: %v", err)
	}
	return &persistence.InternalGetTaskQueueResponse{RangeID: doc.RangeID, TaskQueueInfo: persistence.NewDataBlob(doc.Data, doc.Encoding)}, nil
}

//nolint:unused // The matching store is not yet exposed by the factory.
func (s *matchingQueueRecords) UpdateTaskQueue(ctx context.Context, req *persistence.InternalUpdateTaskQueueRequest) (*persistence.UpdateTaskQueueResponse, error) {
	if req == nil || req.TaskQueueInfo == nil {
		return nil, serviceerror.NewInvalidArgument("task queue information is required")
	}
	key, err := matchingQueueID(req.NamespaceID, req.TaskQueue, req.TaskType)
	if err != nil {
		return nil, err
	}
	filter := bson.D{{Key: "_id", Value: key}, {Key: "range_id", Value: req.PrevRangeID}}
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "range_id", Value: req.RangeID}, {Key: "data", Value: req.TaskQueueInfo.GetData()}, {Key: "encoding", Value: req.TaskQueueInfo.GetEncodingType().String()}}}}
	result, err := s.queues.UpdateOne(ctx, filter, update)
	if err != nil {
		return nil, serviceerror.NewUnavailablef("UpdateTaskQueue: %v", err)
	}
	if result.MatchedCount == 0 {
		return nil, &persistence.ConditionFailedError{Msg: "task queue missing or range ID mismatch"}
	}
	return &persistence.UpdateTaskQueueResponse{}, nil
}

//nolint:unused // The matching store is not yet exposed by the factory.
func (s *matchingQueueRecords) DeleteTaskQueue(ctx context.Context, req *persistence.DeleteTaskQueueRequest) error {
	if req == nil || req.TaskQueue == nil {
		return serviceerror.NewInvalidArgument("task queue key is required")
	}
	key, err := matchingQueueID(req.TaskQueue.NamespaceID, req.TaskQueue.TaskQueueName, req.TaskQueue.TaskQueueType)
	if err != nil {
		return err
	}
	result, err := s.queues.DeleteOne(ctx, bson.D{{Key: "_id", Value: key}, {Key: "range_id", Value: req.RangeID}})
	if err != nil {
		return serviceerror.NewUnavailablef("DeleteTaskQueue: %v", err)
	}
	if result.DeletedCount != 1 {
		return &persistence.ConditionFailedError{Msg: "task queue missing or range ID mismatch"}
	}
	return nil
}

//nolint:unused // The matching store is not yet exposed by the factory.
func (s *matchingQueueRecords) ListTaskQueue(ctx context.Context, req *persistence.ListTaskQueueRequest) (*persistence.InternalListTaskQueueResponse, error) {
	if req == nil || req.PageSize <= 0 {
		return nil, serviceerror.NewInvalidArgument("positive page size is required")
	}
	filter := bson.D{}
	if len(req.PageToken) > 0 {
		var key matchingQueueKey
		if err := bson.Unmarshal(req.PageToken, &key); err != nil || key.NamespaceID == "" {
			return nil, serviceerror.NewInvalidArgument("invalid task queue page token")
		}
		filter = append(filter, bson.E{Key: "_id", Value: bson.D{{Key: "$gt", Value: key}}})
	}
	cursor, err := s.queues.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetLimit(int64(req.PageSize)))
	if err != nil {
		return nil, serviceerror.NewUnavailablef("ListTaskQueue: %v", err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	resp := &persistence.InternalListTaskQueueResponse{}
	var last matchingQueueKey
	for cursor.Next(ctx) {
		var doc matchingQueueDocument
		if err := cursor.Decode(&doc); err != nil {
			return nil, serviceerror.NewUnavailablef("ListTaskQueue: %v", err)
		}
		resp.Items = append(resp.Items, &persistence.InternalListTaskQueueItem{TaskQueue: persistence.NewDataBlob(doc.Data, doc.Encoding), RangeID: doc.RangeID})
		last = doc.ID
	}
	if err := cursor.Err(); err != nil {
		return nil, serviceerror.NewUnavailablef("ListTaskQueue: %v", err)
	}
	if len(resp.Items) == req.PageSize {
		resp.NextPageToken, err = bson.Marshal(last)
		if err != nil {
			return nil, serviceerror.NewInternalf("ListTaskQueue: %v", err)
		}
	}
	return resp, nil
}
