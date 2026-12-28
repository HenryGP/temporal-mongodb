package mongodb

import (
	"context"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
)

//nolint:unused // The factory enables this operation when the execution store is complete.
func (s *executionRecords) CreateWorkflowExecution(ctx context.Context, req *persistence.InternalCreateWorkflowExecutionRequest) (*persistence.InternalCreateWorkflowExecutionResponse, error) {
	if req == nil || req.NewWorkflowSnapshot.ExecutionState == nil || req.NewWorkflowSnapshot.ExecutionInfoBlob == nil || req.NewWorkflowSnapshot.ExecutionStateBlob == nil {
		return nil, serviceerror.NewInvalidArgument("workflow snapshot and execution state are required")
	}
	snapshot := &req.NewWorkflowSnapshot
	if snapshot.RunID == "" || snapshot.RunID != snapshot.ExecutionState.GetRunId() || snapshot.WorkflowID == "" || snapshot.NamespaceID == "" {
		return nil, serviceerror.NewInvalidArgument("workflow identity is invalid")
	}
	if req.CheckRunAlreadyExists {
		return nil, serviceerror.NewInvalidArgument("run existence capability is not supported")
	}
	for _, event := range req.NewWorkflowNewEvents {
		if err := s.history.AppendHistoryNodes(ctx, event); err != nil {
			return nil, err
		}
	}
	key := currentExecutionKey{ShardID: req.ShardID, NamespaceID: snapshot.NamespaceID, WorkflowID: snapshot.WorkflowID, ArchetypeID: int32(req.ArchetypeID)}
	err := s.historyTasks.withShardWrite(ctx, req.ShardID, req.RangeID, func(tx context.Context) error {
		var current currentExecutionDocument
		err := s.current.FindOne(tx, bson.D{{Key: "_id", Value: key}}).Decode(&current)
		exists := err == nil
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return err
		}
		conflict := func() error {
			result := &persistence.CurrentWorkflowConditionFailedError{Msg: "workflow execution creation condition failed"}
			if exists {
				result.RunID = current.RunID
				result.State = current.State
				result.Status = current.Status
				result.LastWriteVersion = current.LastWriteVersion
				result.StartTime = current.StartTime
				if current.StateBlob != nil {
					state, err := serialization.NewSerializer().WorkflowExecutionStateFromBlob(current.StateBlob.blob())
					if err != nil {
						return err
					}
					result.RequestIDs = state.GetRequestIds()
					result.FirstExecutionRunID = state.GetFirstExecutionRunId()
				}
			}
			return result
		}
		switch req.Mode {
		case persistence.CreateWorkflowModeBrandNew:
			if exists && current.RunID != req.PreviousRunID {
				return conflict()
			}
		case persistence.CreateWorkflowModeUpdateCurrent:
			if !exists || current.RunID != req.PreviousRunID || current.LastWriteVersion != req.PreviousLastWriteVersion || current.State != enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED {
				return conflict()
			}
		case persistence.CreateWorkflowModeBypassCurrent:
			if exists && current.RunID == snapshot.RunID {
				return conflict()
			}
		default:
			return serviceerror.NewInternalf("unknown workflow creation mode: %v", req.Mode)
		}
		if req.Mode != persistence.CreateWorkflowModeBypassCurrent {
			state := snapshot.ExecutionState
			var start *time.Time
			if state.GetStartTime() != nil {
				t := state.GetStartTime().AsTime()
				start = &t
			}
			doc := currentExecutionDocument{ID: key, RunID: snapshot.RunID, CreateRequestID: state.GetCreateRequestId(), State: state.GetState(), Status: state.GetStatus(), LastWriteVersion: snapshot.LastWriteVersion, StateBlob: toStoredBlob(snapshot.ExecutionStateBlob), StartTime: start}
			if req.Mode == persistence.CreateWorkflowModeBrandNew {
				_, err = s.current.InsertOne(tx, doc)
			} else {
				_, err = s.current.ReplaceOne(tx, bson.D{{Key: "_id", Value: key}}, doc)
			}
			if err != nil {
				return err
			}
		}
		if err := s.insertWorkflowSnapshot(tx, req.ShardID, snapshot); err != nil {
			return err
		}
		return s.historyTasks.insertHistoryTasks(tx, req.ShardID, snapshot.Tasks)
	})
	if err != nil {
		if _, ok := errors.AsType[*persistence.CurrentWorkflowConditionFailedError](err); ok {
			return nil, err
		}
		if _, ok := errors.AsType[*persistence.WorkflowConditionFailedError](err); ok {
			return nil, err
		}
		if _, ok := errors.AsType[*persistence.ConditionFailedError](err); ok {
			return nil, err
		}
		if _, ok := errors.AsType[*persistence.ShardOwnershipLostError](err); ok {
			return nil, err
		}
		if _, ok := errors.AsType[*serviceerror.InvalidArgument](err); ok {
			return nil, err
		}
		if _, ok := errors.AsType[*serviceerror.Internal](err); ok {
			return nil, err
		}
		return nil, serviceerror.NewUnavailablef("CreateWorkflowExecution: %v", err)
	}
	return &persistence.InternalCreateWorkflowExecutionResponse{}, nil
}
