package mongodb

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
)

// UpdateWorkflowExecution appends history first, then atomically updates mutable state,
// current execution, tasks, and any continue-as-new snapshot under the shard fence.
//
//nolint:unused // The execution store is not yet exposed by the factory.
func (s *executionRecords) UpdateWorkflowExecution(ctx context.Context, req *persistence.InternalUpdateWorkflowExecutionRequest) error {
	if req == nil {
		return serviceerror.NewInvalidArgument("workflow update is required")
	}
	m := &req.UpdateWorkflowMutation
	if m.ExecutionState == nil || m.ExecutionInfoBlob == nil || m.ExecutionStateBlob == nil || m.NamespaceID == "" || m.WorkflowID == "" || m.RunID == "" || m.RunID != m.ExecutionState.GetRunId() {
		return serviceerror.NewInvalidArgument("workflow mutation identity and state are required")
	}
	if req.CheckRunAlreadyExists {
		return serviceerror.NewInvalidArgument("run existence capability is not supported")
	}
	if n := req.NewWorkflowSnapshot; n != nil && (n.ExecutionState == nil || n.ExecutionInfoBlob == nil || n.ExecutionStateBlob == nil || n.NamespaceID != m.NamespaceID || n.WorkflowID != m.WorkflowID || n.RunID == "" || n.RunID != n.ExecutionState.GetRunId()) {
		return serviceerror.NewInvalidArgument("new workflow snapshot identity and state are invalid")
	}
	for _, events := range [][]*persistence.InternalAppendHistoryNodesRequest{req.UpdateWorkflowNewEvents, req.NewWorkflowNewEvents} {
		for _, event := range events {
			if err := s.history.AppendHistoryNodes(ctx, event); err != nil {
				return err
			}
		}
	}
	err := s.historyTasks.withShardWrite(ctx, req.ShardID, req.RangeID, func(tx context.Context) error {
		key := currentExecutionKey{ShardID: req.ShardID, NamespaceID: m.NamespaceID, WorkflowID: m.WorkflowID, ArchetypeID: int32(req.ArchetypeID)}
		var current currentExecutionDocument
		err := s.current.FindOne(tx, bson.D{{Key: "_id", Value: key}}).Decode(&current)
		exists := err == nil
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return err
		}
		conflict := func(message string) error {
			result := &persistence.CurrentWorkflowConditionFailedError{Msg: message, RunID: current.RunID, State: current.State, Status: current.Status, LastWriteVersion: current.LastWriteVersion, StartTime: current.StartTime}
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
		case persistence.UpdateWorkflowModeIgnoreCurrent:
		case persistence.UpdateWorkflowModeBypassCurrent:
			if exists && current.RunID == m.RunID {
				return conflict("workflow is current")
			}
		case persistence.UpdateWorkflowModeUpdateCurrent:
			if !exists || current.RunID != m.RunID {
				return conflict("current workflow condition failed")
			}
			state, blob, version, run := m.ExecutionState, m.ExecutionStateBlob, m.LastWriteVersion, m.RunID
			if n := req.NewWorkflowSnapshot; n != nil {
				state, blob, version, run = n.ExecutionState, n.ExecutionStateBlob, n.LastWriteVersion, n.RunID
			}
			var start *time.Time
			if state.GetStartTime() != nil {
				t := state.GetStartTime().AsTime()
				start = &t
			}
			doc := currentExecutionDocument{ID: key, RunID: run, CreateRequestID: state.GetCreateRequestId(), State: state.GetState(), Status: state.GetStatus(), LastWriteVersion: version, StateBlob: toStoredBlob(blob), StartTime: start}
			if _, err := s.current.ReplaceOne(tx, bson.D{{Key: "_id", Value: key}}, doc); err != nil {
				return err
			}
		default:
			return serviceerror.NewInvalidArgument("unknown workflow update mode")
		}
		if err := s.applyWorkflowMutation(tx, req.ShardID, m); err != nil {
			return err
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
	return serviceerror.NewUnavailablef("UpdateWorkflowExecution: %v", err)
}

//nolint:unused // Used by the internal mutation path until the store is exposed.
func (s *executionRecords) applyWorkflowMutation(ctx context.Context, shard int32, m *persistence.InternalWorkflowMutation) error {
	key := executionKey{ShardID: shard, NamespaceID: m.NamespaceID, WorkflowID: m.WorkflowID, RunID: m.RunID}
	var old executionDocument
	err := s.executions.FindOne(ctx, bson.D{{Key: "_id", Value: key}}).Decode(&old)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return &persistence.WorkflowConditionFailedError{Msg: "workflow execution does not exist"}
	}
	if err != nil {
		return err
	}
	if (m.DBRecordVersion == 0 && old.NextEventID != m.Condition) || (m.DBRecordVersion != 0 && old.DBRecordVersion != m.DBRecordVersion-1) {
		return &persistence.WorkflowConditionFailedError{Msg: fmt.Sprintf("workflow update condition failed: next event %d, record version %d", old.NextEventID, old.DBRecordVersion), NextEventID: old.NextEventID, DBRecordVersion: old.DBRecordVersion}
	}
	sequence := old.BufferedEventSequence
	if m.NewBufferedEvents != nil {
		sequence++
	}
	doc := executionDocument{BufferedEventSequence: sequence, ID: key, Info: toStoredBlob(m.ExecutionInfoBlob), State: toStoredBlob(m.ExecutionStateBlob), Checksum: toStoredBlob(m.Checksum), NextEventID: m.NextEventID, DBRecordVersion: m.DBRecordVersion}
	if _, err := s.executions.ReplaceOne(ctx, bson.D{{Key: "_id", Value: key}}, doc); err != nil {
		return err
	}
	if err := s.historyTasks.insertHistoryTasks(ctx, shard, m.Tasks); err != nil {
		return err
	}
	upsert := func(kind, id string, data, metadata *commonpb.DataBlob) error {
		ck := componentKey{Execution: key, Kind: kind, ID: id}
		_, err := s.components.ReplaceOne(ctx, bson.D{{Key: "_id", Value: ck}}, componentDocument{ID: ck, Data: toStoredBlob(data), Metadata: toStoredBlob(metadata)}, options.Replace().SetUpsert(true))
		return err
	}
	remove := func(kind, id string) error {
		_, err := s.components.DeleteOne(ctx, bson.D{{Key: "_id", Value: componentKey{Execution: key, Kind: kind, ID: id}}})
		return err
	}
	for kind, entries := range map[string]map[int64]*commonpb.DataBlob{"activity": m.UpsertActivityInfos, "child": m.UpsertChildExecutionInfos, "cancel": m.UpsertRequestCancelInfos, "signal": m.UpsertSignalInfos} {
		for id, blob := range entries {
			if err := upsert(kind, strconv.FormatInt(id, 10), blob, nil); err != nil {
				return err
			}
		}
	}
	for kind, entries := range map[string]map[int64]struct{}{"activity": m.DeleteActivityInfos, "child": m.DeleteChildExecutionInfos, "cancel": m.DeleteRequestCancelInfos, "signal": m.DeleteSignalInfos} {
		for id := range entries {
			if err := remove(kind, strconv.FormatInt(id, 10)); err != nil {
				return err
			}
		}
	}
	for id, blob := range m.UpsertTimerInfos {
		if err := upsert("timer", id, blob, nil); err != nil {
			return err
		}
	}
	for id := range m.DeleteTimerInfos {
		if err := remove("timer", id); err != nil {
			return err
		}
	}
	for id, node := range m.UpsertChasmNodes {
		if node.CassandraBlob != nil {
			return serviceerror.NewInvalidArgument("Cassandra CHASM blob cannot be stored in MongoDB")
		}
		if err := upsert("chasm", id, node.Data, node.Metadata); err != nil {
			return err
		}
	}
	for id := range m.DeleteChasmNodes {
		if err := remove("chasm", id); err != nil {
			return err
		}
	}
	for id := range m.UpsertSignalRequestedIDs {
		if err := upsert("signal_requested", id, nil, nil); err != nil {
			return err
		}
	}
	for id := range m.DeleteSignalRequestedIDs {
		if err := remove("signal_requested", id); err != nil {
			return err
		}
	}
	if m.ClearBufferedEvents {
		if _, err := s.components.DeleteMany(ctx, bson.D{{Key: "_id.execution", Value: key}, {Key: "_id.kind", Value: "buffered_event"}}); err != nil {
			return err
		}
	}
	if m.NewBufferedEvents != nil {
		if err := upsert("buffered_event", fmt.Sprintf("%020d", sequence), m.NewBufferedEvents, nil); err != nil {
			return err
		}
	}
	return nil
}
