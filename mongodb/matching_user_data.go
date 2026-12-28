package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"sort"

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

//nolint:unused // Used by the matching store under development.
type userDataKey struct {
	NamespaceID string `bson:"namespace_id"`
	Queue       string `bson:"queue"`
}

//nolint:unused // Used by the matching store under development.
type userDataDocument struct {
	ID       userDataKey `bson:"_id"`
	Version  int64       `bson:"version"`
	Data     []byte      `bson:"data"`
	Encoding string      `bson:"encoding"`
	BuildIDs []string    `bson:"build_ids"`
}

//nolint:unused // Used by the matching store under development.
func userNamespace(id string) (string, error) {
	parsed, err := primitives.ParseUUID(id)
	if err != nil {
		return "", serviceerror.NewInternalf("invalid namespace ID: %v", err)
	}
	return primitives.UUIDString(parsed), nil
}

//nolint:unused // The matching store is not yet exposed by the factory.
func (s *matchingQueueRecords) GetTaskQueueUserData(ctx context.Context, req *persistence.GetTaskQueueUserDataRequest) (*persistence.InternalGetTaskQueueUserDataResponse, error) {
	if req == nil {
		return nil, serviceerror.NewInvalidArgument("user data request is required")
	}
	ns, err := userNamespace(req.NamespaceID)
	if err != nil {
		return nil, err
	}
	var doc userDataDocument
	err = s.userData.FindOne(ctx, bson.D{{Key: "_id", Value: userDataKey{NamespaceID: ns, Queue: req.TaskQueue}}}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, serviceerror.NewNotFound("task queue user data not found")
	}
	if err != nil {
		return nil, serviceerror.NewUnavailablef("GetTaskQueueUserData: %v", err)
	}
	return &persistence.InternalGetTaskQueueUserDataResponse{Version: doc.Version, UserData: persistence.NewDataBlob(doc.Data, doc.Encoding)}, nil
}

//nolint:unused // The matching store is not yet exposed by the factory.
func (s *matchingQueueRecords) UpdateTaskQueueUserData(ctx context.Context, req *persistence.InternalUpdateTaskQueueUserDataRequest) error {
	if req == nil {
		return serviceerror.NewInvalidArgument("user data request is required")
	}
	ns, err := userNamespace(req.NamespaceID)
	if err != nil {
		return err
	}
	for _, update := range req.Updates {
		if update == nil || update.UserData == nil {
			return serviceerror.NewInvalidArgument("user data is required")
		}
		if update.Applied != nil {
			*update.Applied = false
		}
		if update.Conflicting != nil {
			*update.Conflicting = false
		}
	}
	session, err := s.userData.Database().Client().StartSession()
	if err != nil {
		return serviceerror.NewUnavailablef("UpdateTaskQueueUserData: %v", err)
	}
	defer session.EndSession(ctx)
	opts := options.Transaction().SetReadConcern(readconcern.Snapshot()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	var conflicting string
	_, err = session.WithTransaction(ctx, func(tx context.Context) (any, error) {
		conflicting = ""
		names := make([]string, 0, len(req.Updates))
		for name := range req.Updates {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			update := req.Updates[name]
			key := userDataKey{NamespaceID: ns, Queue: name}
			var old userDataDocument
			err := s.userData.FindOne(tx, bson.D{{Key: "_id", Value: key}}).Decode(&old)
			if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
				return nil, err
			}
			exists := err == nil
			if (update.Version == 0 && exists) || (update.Version != 0 && (!exists || old.Version != update.Version)) {
				conflicting = name
				return nil, &persistence.ConditionFailedError{Msg: "task queue user data version mismatch"}
			}
			builds := make(map[string]bool, len(old.BuildIDs))
			for _, id := range old.BuildIDs {
				builds[id] = true
			}
			for _, id := range update.BuildIdsAdded {
				builds[id] = true
			}
			for _, id := range update.BuildIdsRemoved {
				delete(builds, id)
			}
			ids := make([]string, 0, len(builds))
			for id := range builds {
				ids = append(ids, id)
			}
			sort.Strings(ids)
			doc := userDataDocument{ID: key, Version: update.Version + 1, Data: update.UserData.GetData(), Encoding: update.UserData.GetEncodingType().String(), BuildIDs: ids}
			if !exists {
				_, err = s.userData.InsertOne(tx, doc)
			} else {
				var result *mongo.UpdateResult
				result, err = s.userData.ReplaceOne(tx, bson.D{{Key: "_id", Value: key}, {Key: "version", Value: update.Version}}, doc)
				if err == nil && result.MatchedCount != 1 {
					conflicting = name
					return nil, &persistence.ConditionFailedError{Msg: "task queue user data version mismatch"}
				}
			}
			if mongo.IsDuplicateKeyError(err) {
				conflicting = name
				return nil, &persistence.ConditionFailedError{Msg: "task queue user data version mismatch"}
			}
			if err != nil {
				return nil, err
			}
		}
		return nil, nil
	}, opts)
	if conflicting != "" {
		if flag := req.Updates[conflicting].Conflicting; flag != nil {
			*flag = true
		}
	}
	for _, update := range req.Updates {
		if update.Applied != nil {
			*update.Applied = err == nil
		}
	}
	if err != nil {
		if _, ok := errors.AsType[*persistence.ConditionFailedError](err); ok {
			return err
		}
		return serviceerror.NewUnavailablef("UpdateTaskQueueUserData: %v", err)
	}
	return nil
}

//nolint:unused // The matching store is not yet exposed by the factory.
func (s *matchingQueueRecords) ListTaskQueueUserDataEntries(ctx context.Context, req *persistence.ListTaskQueueUserDataEntriesRequest) (*persistence.InternalListTaskQueueUserDataEntriesResponse, error) {
	if req == nil || req.PageSize <= 0 {
		return nil, serviceerror.NewInvalidArgument("positive page size is required")
	}
	ns, err := userNamespace(req.NamespaceID)
	if err != nil {
		return nil, err
	}
	var last string
	if len(req.NextPageToken) > 0 {
		if err := json.Unmarshal(req.NextPageToken, &last); err != nil || last == "" {
			return nil, serviceerror.NewInvalidArgument("invalid user data page token")
		}
	}
	filter := bson.D{{Key: "_id.namespace_id", Value: ns}, {Key: "_id.queue", Value: bson.D{{Key: "$gt", Value: last}}}}
	cursor, err := s.userData.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id.queue", Value: 1}}).SetLimit(int64(req.PageSize)))
	if err != nil {
		return nil, serviceerror.NewUnavailablef("ListTaskQueueUserDataEntries: %v", err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	resp := &persistence.InternalListTaskQueueUserDataEntriesResponse{}
	for cursor.Next(ctx) {
		var doc userDataDocument
		if err := cursor.Decode(&doc); err != nil {
			return nil, serviceerror.NewUnavailablef("ListTaskQueueUserDataEntries: %v", err)
		}
		last = doc.ID.Queue
		resp.Entries = append(resp.Entries, persistence.InternalTaskQueueUserDataEntry{TaskQueue: last, Version: doc.Version, Data: persistence.NewDataBlob(doc.Data, doc.Encoding)})
	}
	if err := cursor.Err(); err != nil {
		return nil, serviceerror.NewUnavailablef("ListTaskQueueUserDataEntries: %v", err)
	}
	if len(resp.Entries) == req.PageSize {
		resp.NextPageToken, err = json.Marshal(last)
		if err != nil {
			return nil, serviceerror.NewInternal(err.Error())
		}
	}
	return resp, nil
}

//nolint:unused // The matching store is not yet exposed by the factory.
func (s *matchingQueueRecords) GetTaskQueuesByBuildId(ctx context.Context, req *persistence.GetTaskQueuesByBuildIdRequest) ([]string, error) {
	if req == nil {
		return nil, serviceerror.NewInvalidArgument("build ID request is required")
	}
	ns, err := userNamespace(req.NamespaceID)
	if err != nil {
		return nil, err
	}
	cursor, err := s.userData.Find(ctx, bson.D{{Key: "_id.namespace_id", Value: ns}, {Key: "build_ids", Value: req.BuildID}}, options.Find().SetSort(bson.D{{Key: "_id.queue", Value: 1}}))
	if err != nil {
		return nil, serviceerror.NewUnavailablef("GetTaskQueuesByBuildId: %v", err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	var queues []string
	for cursor.Next(ctx) {
		var doc userDataDocument
		if err := cursor.Decode(&doc); err != nil {
			return nil, serviceerror.NewUnavailablef("GetTaskQueuesByBuildId: %v", err)
		}
		queues = append(queues, doc.ID.Queue)
	}
	if err := cursor.Err(); err != nil {
		return nil, serviceerror.NewUnavailablef("GetTaskQueuesByBuildId: %v", err)
	}
	return queues, nil
}

//nolint:unused // The matching store is not yet exposed by the factory.
func (s *matchingQueueRecords) CountTaskQueuesByBuildId(ctx context.Context, req *persistence.CountTaskQueuesByBuildIdRequest) (int, error) {
	if req == nil {
		return 0, serviceerror.NewInvalidArgument("build ID request is required")
	}
	ns, err := userNamespace(req.NamespaceID)
	if err != nil {
		return 0, err
	}
	count, err := s.userData.CountDocuments(ctx, bson.D{{Key: "_id.namespace_id", Value: ns}, {Key: "build_ids", Value: req.BuildID}})
	if err != nil {
		return 0, serviceerror.NewUnavailablef("CountTaskQueuesByBuildId: %v", err)
	}
	return int(count), nil
}
