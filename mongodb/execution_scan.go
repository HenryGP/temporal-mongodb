package mongodb

import (
	"context"
	"encoding/json"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
)

func (s *executionRecords) ListConcreteExecutions(ctx context.Context, req *persistence.ListConcreteExecutionsRequest) (*persistence.InternalListConcreteExecutionsResponse, error) {
	if req == nil || req.PageSize <= 0 {
		return nil, serviceerror.NewInvalidArgument("positive page size is required")
	}
	filter := bson.D{{Key: "_id.shard_id", Value: req.ShardID}}
	if len(req.PageToken) != 0 {
		var key executionKey
		if err := json.Unmarshal(req.PageToken, &key); err != nil || key.ShardID != req.ShardID || key.NamespaceID == "" || key.WorkflowID == "" || key.RunID == "" {
			return nil, serviceerror.NewInvalidArgument("invalid execution page token")
		}
		filter = append(filter, bson.E{Key: "$or", Value: bson.A{
			bson.D{{Key: "_id.namespace_id", Value: bson.D{{Key: "$gt", Value: key.NamespaceID}}}},
			bson.D{{Key: "_id.namespace_id", Value: key.NamespaceID}, {Key: "_id.workflow_id", Value: bson.D{{Key: "$gt", Value: key.WorkflowID}}}},
			bson.D{{Key: "_id.namespace_id", Value: key.NamespaceID}, {Key: "_id.workflow_id", Value: key.WorkflowID}, {Key: "_id.run_id", Value: bson.D{{Key: "$gt", Value: key.RunID}}}},
		}})
	}
	cursor, err := s.executions.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id.namespace_id", Value: 1}, {Key: "_id.workflow_id", Value: 1}, {Key: "_id.run_id", Value: 1}}).SetLimit(int64(req.PageSize)))
	if err != nil {
		return nil, serviceerror.NewUnavailablef("ListConcreteExecutions: %v", err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	result := &persistence.InternalListConcreteExecutionsResponse{}
	var last executionKey
	for cursor.Next(ctx) {
		var doc executionDocument
		if err := cursor.Decode(&doc); err != nil {
			return nil, serviceerror.NewUnavailablef("ListConcreteExecutions: %v", err)
		}
		last = doc.ID
		result.States = append(result.States, &persistence.InternalWorkflowMutableState{ExecutionInfo: doc.Info.blob(), ExecutionState: doc.State.blob(), NextEventID: doc.NextEventID})
	}
	if err := cursor.Err(); err != nil {
		return nil, serviceerror.NewUnavailablef("ListConcreteExecutions: %v", err)
	}
	if len(result.States) == req.PageSize {
		result.NextPageToken, err = json.Marshal(last)
		if err != nil {
			return nil, serviceerror.NewInternalf("ListConcreteExecutions: %v", err)
		}
	}
	return result, nil
}
