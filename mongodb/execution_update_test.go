//go:build integration

package mongodb

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/service/history/tasks"
)

func TestWorkflowMutationAtomicity(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_mutation_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	shards := db.Collection("shards")
	_, err = shards.InsertOne(ctx, shardDocument{ID: 1, RangeID: 10})
	require.NoError(t, err)
	store := &executionRecords{current: db.Collection("current_executions"), executions: db.Collection("workflow_executions"), components: db.Collection("execution_components"), historyTasks: &historyTaskRecords{shards: shards, tasks: db.Collection("history_tasks")}}
	state := &persistencespb.WorkflowExecutionState{RunId: "run", State: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING}
	stateBlob, err := serialization.NewSerializer().WorkflowExecutionStateToBlob(state)
	require.NoError(t, err)
	blob := persistence.NewDataBlob([]byte("data"), "Proto3")
	_, err = store.CreateWorkflowExecution(ctx, &persistence.InternalCreateWorkflowExecutionRequest{ShardID: 1, RangeID: 10, NewWorkflowSnapshot: persistence.InternalWorkflowSnapshot{NamespaceID: "ns", WorkflowID: "wf", RunID: "run", ExecutionState: state, ExecutionStateBlob: stateBlob, ExecutionInfoBlob: blob, NextEventID: 3}})
	require.NoError(t, err)
	update := &persistence.InternalUpdateWorkflowExecutionRequest{ShardID: 1, RangeID: 10, Mode: persistence.UpdateWorkflowModeUpdateCurrent, UpdateWorkflowMutation: persistence.InternalWorkflowMutation{NamespaceID: "ns", WorkflowID: "wf", RunID: "run", ExecutionState: state, ExecutionStateBlob: stateBlob, ExecutionInfoBlob: blob, Condition: 3, NextEventID: 4, NewBufferedEvents: blob, UpsertSignalRequestedIDs: map[string]struct{}{"id": {}}, Tasks: map[tasks.Category][]persistence.InternalHistoryTask{tasks.CategoryTransfer: {{Key: tasks.NewImmediateKey(5), Blob: blob}}}}}
	require.NoError(t, store.UpdateWorkflowExecution(ctx, update))
	get := &persistence.GetWorkflowExecutionRequest{ShardID: 1, NamespaceID: "ns", WorkflowID: "wf", RunID: "run"}
	got, err := store.GetWorkflowExecution(ctx, get)
	require.NoError(t, err)
	require.EqualValues(t, 4, got.State.NextEventID)
	require.Equal(t, []string{"id"}, got.State.SignalRequestedIDs)
	require.Len(t, got.State.BufferedEvents, 1)
	// A failed condition rolls back current, state, and tasks.
	update.UpdateWorkflowMutation.NextEventID = 5
	update.UpdateWorkflowMutation.Tasks = map[tasks.Category][]persistence.InternalHistoryTask{tasks.CategoryTransfer: {{Key: tasks.NewImmediateKey(6), Blob: blob}}}
	require.ErrorAs(t, store.UpdateWorkflowExecution(ctx, update), new(*persistence.WorkflowConditionFailedError))
	got, err = store.GetWorkflowExecution(ctx, get)
	require.NoError(t, err)
	require.EqualValues(t, 4, got.State.NextEventID)
	count, err := db.Collection("history_tasks").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	update.UpdateWorkflowMutation.Condition = 4
	update.UpdateWorkflowMutation.NewBufferedEvents = persistence.NewDataBlob([]byte("second"), "Proto3")
	require.NoError(t, store.UpdateWorkflowExecution(ctx, update))
	got, err = store.GetWorkflowExecution(ctx, get)
	require.NoError(t, err)
	require.Len(t, got.State.BufferedEvents, 2)
	require.Equal(t, []byte("data"), got.State.BufferedEvents[0].Data)
	require.Equal(t, []byte("second"), got.State.BufferedEvents[1].Data)
	update.RangeID = 9
	update.UpdateWorkflowMutation.Condition = 5
	require.ErrorAs(t, store.UpdateWorkflowExecution(ctx, update), new(*persistence.ShardOwnershipLostError))
	update.RangeID = 10
	update.UpdateWorkflowMutation.ClearBufferedEvents = true
	update.UpdateWorkflowMutation.NewBufferedEvents = nil
	update.UpdateWorkflowMutation.DeleteSignalRequestedIDs = map[string]struct{}{"id": {}}
	update.UpdateWorkflowMutation.UpsertSignalRequestedIDs = nil
	update.UpdateWorkflowMutation.Tasks = nil
	require.NoError(t, store.UpdateWorkflowExecution(ctx, update))
	got, err = store.GetWorkflowExecution(ctx, get)
	require.NoError(t, err)
	require.Empty(t, got.State.BufferedEvents)
	require.Empty(t, got.State.SignalRequestedIDs)
}

func TestConcurrentWorkflowMutations(t *testing.T) {
	_, store := executionSuiteStores(t)
	s := store.(*executionStore)
	ctx := t.Context()
	_, err := s.shards.InsertOne(ctx, shardDocument{ID: 99, RangeID: 10})
	require.NoError(t, err)
	state := &persistencespb.WorkflowExecutionState{RunId: "run", State: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING}
	stateBlob, err := serialization.NewSerializer().WorkflowExecutionStateToBlob(state)
	require.NoError(t, err)
	info := persistence.NewDataBlob([]byte("info"), "Proto3")
	_, err = s.CreateWorkflowExecution(ctx, &persistence.InternalCreateWorkflowExecutionRequest{ShardID: 99, RangeID: 10, NewWorkflowSnapshot: persistence.InternalWorkflowSnapshot{NamespaceID: "ns", WorkflowID: "wf", RunID: "run", ExecutionState: state, ExecutionStateBlob: stateBlob, ExecutionInfoBlob: info, NextEventID: 3}})
	require.NoError(t, err)
	results := make(chan error, 2)
	for _, id := range []int64{1, 2} {
		go func() {
			results <- s.UpdateWorkflowExecution(ctx, &persistence.InternalUpdateWorkflowExecutionRequest{ShardID: 99, RangeID: 10, Mode: persistence.UpdateWorkflowModeUpdateCurrent, UpdateWorkflowMutation: persistence.InternalWorkflowMutation{NamespaceID: "ns", WorkflowID: "wf", RunID: "run", ExecutionState: state, ExecutionStateBlob: stateBlob, ExecutionInfoBlob: info, Condition: 3, NextEventID: 4, Tasks: map[tasks.Category][]persistence.InternalHistoryTask{tasks.CategoryTransfer: {{Key: tasks.NewImmediateKey(id), Blob: info}}}}})
		}()
	}
	successes, conflicts := 0, 0
	for range 2 {
		err := <-results
		if err == nil {
			successes++
		} else {
			require.ErrorAs(t, err, new(*persistence.WorkflowConditionFailedError))
			conflicts++
		}
	}
	require.Equal(t, 1, successes)
	require.Equal(t, 1, conflicts)
	count, err := s.tasks.CountDocuments(ctx, bson.D{{Key: "_id.shard_id", Value: 99}})
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
}
