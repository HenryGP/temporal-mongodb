package mongodb

import (
	"context"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
)

//nolint:unused // The execution store is not yet exposed by the factory.
func (s *executionRecords) DeleteWorkflowExecution(ctx context.Context, req *persistence.DeleteWorkflowExecutionRequest) error {
	if req == nil {
		return serviceerror.NewInvalidArgument("workflow execution request is required")
	}
	key := executionKey{ShardID: req.ShardID, NamespaceID: req.NamespaceID, WorkflowID: req.WorkflowID, RunID: req.RunID}
	session, err := s.executions.Database().Client().StartSession()
	if err != nil {
		return serviceerror.NewUnavailablef("DeleteWorkflowExecution: %v", err)
	}
	defer session.EndSession(ctx)
	opts := options.Transaction().SetReadConcern(readconcern.Snapshot()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	_, err = session.WithTransaction(ctx, func(tx context.Context) (any, error) {
		if _, err := s.components.DeleteMany(tx, bson.D{{Key: "_id.execution", Value: key}}); err != nil {
			return nil, err
		}
		_, err := s.executions.DeleteOne(tx, bson.D{{Key: "_id", Value: key}})
		return nil, err
	}, opts)
	if err != nil {
		return serviceerror.NewUnavailablef("DeleteWorkflowExecution: %v", err)
	}
	return nil
}

//nolint:unused // The execution store is not yet exposed by the factory.
func (s *executionRecords) DeleteCurrentWorkflowExecution(ctx context.Context, req *persistence.DeleteCurrentWorkflowExecutionRequest) error {
	if req == nil {
		return serviceerror.NewInvalidArgument("current execution request is required")
	}
	key := currentExecutionKey{ShardID: req.ShardID, NamespaceID: req.NamespaceID, WorkflowID: req.WorkflowID, ArchetypeID: int32(req.ArchetypeID)}
	_, err := s.current.DeleteOne(ctx, bson.D{{Key: "_id", Value: key}, {Key: "run_id", Value: req.RunID}})
	if err != nil {
		return serviceerror.NewUnavailablef("DeleteCurrentWorkflowExecution: %v", err)
	}
	return nil
}
