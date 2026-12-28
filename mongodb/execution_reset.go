package mongodb

import (
	"context"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
)

func validSnapshot(s *persistence.InternalWorkflowSnapshot) bool {
	return s != nil && s.NamespaceID != "" && s.WorkflowID != "" && s.RunID != "" && s.ExecutionState != nil && s.RunID == s.ExecutionState.GetRunId() && s.ExecutionInfoBlob != nil && s.ExecutionStateBlob != nil
}

// replaceWorkflowSnapshot checks the existing version and replaces every component.
func (s *executionRecords) replaceWorkflowSnapshot(ctx context.Context, shard int32, snapshot *persistence.InternalWorkflowSnapshot) error {
	key := executionKey{ShardID: shard, NamespaceID: snapshot.NamespaceID, WorkflowID: snapshot.WorkflowID, RunID: snapshot.RunID}
	var old executionDocument
	err := s.executions.FindOne(ctx, bson.D{{Key: "_id", Value: key}}).Decode(&old)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return &persistence.ConditionFailedError{Msg: "workflow execution does not exist"}
	}
	if err != nil {
		return err
	}
	if (snapshot.DBRecordVersion == 0 && old.NextEventID != snapshot.Condition) || (snapshot.DBRecordVersion != 0 && old.DBRecordVersion != snapshot.DBRecordVersion-1) {
		return &persistence.WorkflowConditionFailedError{Msg: "workflow snapshot condition failed", NextEventID: old.NextEventID, DBRecordVersion: old.DBRecordVersion}
	}
	if _, err = s.components.DeleteMany(ctx, bson.D{{Key: "_id.execution", Value: key}}); err != nil {
		return err
	}
	if _, err = s.executions.DeleteOne(ctx, bson.D{{Key: "_id", Value: key}}); err != nil {
		return err
	}
	if err = s.insertWorkflowSnapshot(ctx, shard, snapshot); err != nil {
		return err
	}
	return s.historyTasks.insertHistoryTasks(ctx, shard, snapshot.Tasks)
}

func executionWriteError(operation string, err error) error {
	if err == nil {
		return nil
	}
	var wf *persistence.WorkflowConditionFailedError
	var cur *persistence.CurrentWorkflowConditionFailedError
	var cond *persistence.ConditionFailedError
	var shard *persistence.ShardOwnershipLostError
	var invalid *serviceerror.InvalidArgument
	if errors.As(err, &wf) || errors.As(err, &cur) || errors.As(err, &cond) || errors.As(err, &shard) || errors.As(err, &invalid) {
		return err
	}
	return serviceerror.NewUnavailablef("%s: %v", operation, err)
}

func (s *executionRecords) SetWorkflowExecution(ctx context.Context, req *persistence.InternalSetWorkflowExecutionRequest) error {
	if req == nil || !validSnapshot(&req.SetWorkflowSnapshot) {
		return serviceerror.NewInvalidArgument("valid workflow snapshot is required")
	}
	err := s.historyTasks.withShardWrite(ctx, req.ShardID, req.RangeID, func(tx context.Context) error {
		return s.replaceWorkflowSnapshot(tx, req.ShardID, &req.SetWorkflowSnapshot)
	})
	return executionWriteError("SetWorkflowExecution", err)
}

func (s *executionRecords) ConflictResolveWorkflowExecution(ctx context.Context, req *persistence.InternalConflictResolveWorkflowExecutionRequest) error {
	if req == nil || !validSnapshot(&req.ResetWorkflowSnapshot) {
		return serviceerror.NewInvalidArgument("valid reset workflow snapshot is required")
	}
	reset := &req.ResetWorkflowSnapshot
	if n := req.NewWorkflowSnapshot; n != nil && (!validSnapshot(n) || n.NamespaceID != reset.NamespaceID || n.WorkflowID != reset.WorkflowID) {
		return serviceerror.NewInvalidArgument("invalid new workflow snapshot")
	}
	if m := req.CurrentWorkflowMutation; m != nil && (m.NamespaceID != reset.NamespaceID || m.WorkflowID != reset.WorkflowID || m.RunID == "" || m.ExecutionState == nil || m.RunID != m.ExecutionState.GetRunId() || m.ExecutionStateBlob == nil || m.ExecutionInfoBlob == nil) {
		return serviceerror.NewInvalidArgument("invalid current workflow mutation")
	}
	for _, events := range [][]*persistence.InternalAppendHistoryNodesRequest{req.CurrentWorkflowEventsNewEvents, req.ResetWorkflowEventsNewEvents, req.NewWorkflowEventsNewEvents} {
		for _, event := range events {
			if err := s.history.AppendHistoryNodes(ctx, event); err != nil {
				return err
			}
		}
	}
	err := s.historyTasks.withShardWrite(ctx, req.ShardID, req.RangeID, func(tx context.Context) error {
		key := currentExecutionKey{ShardID: req.ShardID, NamespaceID: reset.NamespaceID, WorkflowID: reset.WorkflowID, ArchetypeID: int32(req.ArchetypeID)}
		var current currentExecutionDocument
		err := s.current.FindOne(tx, bson.D{{Key: "_id", Value: key}}).Decode(&current)
		exists := err == nil
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return err
		}
		conflict := func() error {
			result := &persistence.CurrentWorkflowConditionFailedError{Msg: "current workflow condition failed", RunID: current.RunID, State: current.State, Status: current.Status, LastWriteVersion: current.LastWriteVersion, StartTime: current.StartTime}
			if current.StateBlob != nil {
				state, err := serialization.NewSerializer().WorkflowExecutionStateFromBlob(current.StateBlob.blob())
				if err != nil {
					return err
				}
				result.RequestIDs = state.GetRequestIds()
				result.FirstExecutionRunID = state.GetFirstExecutionRunId()
			}
			return result
		}
		switch req.Mode {
		case persistence.ConflictResolveWorkflowModeBypassCurrent:
			if exists && current.RunID == reset.RunID {
				return conflict()
			}
		case persistence.ConflictResolveWorkflowModeUpdateCurrent:
			previous := reset.RunID
			if req.CurrentWorkflowMutation != nil {
				previous = req.CurrentWorkflowMutation.RunID
			}
			if !exists || current.RunID != previous {
				return conflict()
			}
			target := reset
			if req.NewWorkflowSnapshot != nil {
				target = req.NewWorkflowSnapshot
			}
			state := target.ExecutionState
			var start *time.Time
			if state.GetStartTime() != nil {
				t := state.GetStartTime().AsTime()
				start = &t
			}
			doc := currentExecutionDocument{ID: key, RunID: target.RunID, CreateRequestID: state.GetCreateRequestId(), State: state.GetState(), Status: state.GetStatus(), LastWriteVersion: target.LastWriteVersion, StateBlob: toStoredBlob(target.ExecutionStateBlob), StartTime: start}
			if _, err := s.current.ReplaceOne(tx, bson.D{{Key: "_id", Value: key}}, doc); err != nil {
				return err
			}
		default:
			return serviceerror.NewInvalidArgument("unknown conflict resolution mode")
		}
		if err := s.replaceWorkflowSnapshot(tx, req.ShardID, reset); err != nil {
			return err
		}
		if m := req.CurrentWorkflowMutation; m != nil {
			if err := s.applyWorkflowMutation(tx, req.ShardID, m); err != nil {
				return err
			}
		}
		if n := req.NewWorkflowSnapshot; n != nil {
			if err := s.insertWorkflowSnapshot(tx, req.ShardID, n); err != nil {
				return err
			}
			if err := s.historyTasks.insertHistoryTasks(tx, req.ShardID, n.Tasks); err != nil {
				return err
			}
		}
		return nil
	})
	return executionWriteError("ConflictResolveWorkflowExecution", err)
}
