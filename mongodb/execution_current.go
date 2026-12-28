package mongodb

import (
	"context"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/persistence"
)

//nolint:unused // Used by the execution store as its remaining methods are implemented.
type currentExecutionKey struct {
	ShardID     int32  `bson:"shard_id"`
	NamespaceID string `bson:"namespace_id"`
	WorkflowID  string `bson:"workflow_id"`
	ArchetypeID int32  `bson:"archetype_id"`
}

//nolint:unused // Used by the execution store as its remaining methods are implemented.
type currentExecutionDocument struct {
	ID               currentExecutionKey             `bson:"_id"`
	RunID            string                          `bson:"run_id"`
	CreateRequestID  string                          `bson:"create_request_id"`
	State            enumsspb.WorkflowExecutionState `bson:"state"`
	Status           enumspb.WorkflowExecutionStatus `bson:"status"`
	LastWriteVersion int64                           `bson:"last_write_version"`
	StateBlob        *storedBlob                     `bson:"state_blob"`
	StartTime        *time.Time                      `bson:"start_time"`
}

//nolint:unused // The factory enables this store once the full interface is implemented.
type executionRecords struct {
	current, executions, components *mongo.Collection
	historyTasks                    *historyTaskRecords
	history                         *historyRecords
}

//nolint:unused // Exposed through the execution store once all required methods are implemented.
func (s *executionRecords) GetCurrentExecution(ctx context.Context, req *persistence.GetCurrentExecutionRequest) (*persistence.InternalGetCurrentExecutionResponse, error) {
	if req == nil {
		return nil, serviceerror.NewInvalidArgument("current execution request is required")
	}
	key := currentExecutionKey{ShardID: req.ShardID, NamespaceID: req.NamespaceID, WorkflowID: req.WorkflowID, ArchetypeID: int32(req.ArchetypeID)}
	var doc currentExecutionDocument
	err := s.current.FindOne(ctx, bson.D{{Key: "_id", Value: key}}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, serviceerror.NewNotFound("current workflow execution not found")
	}
	if err != nil {
		return nil, serviceerror.NewUnavailablef("GetCurrentExecution: %v", err)
	}
	return &persistence.InternalGetCurrentExecutionResponse{RunID: doc.RunID, ExecutionState: &persistencespb.WorkflowExecutionState{CreateRequestId: doc.CreateRequestID, State: doc.State, Status: doc.Status}}, nil
}
