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

func TestCreateWorkflowTransaction(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_create_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	shards := db.Collection("shards")
	_, err = shards.InsertOne(ctx, shardDocument{ID: 1, RangeID: 10})
	require.NoError(t, err)
	store := &executionRecords{current: db.Collection("current_executions"), executions: db.Collection("workflow_executions"), components: db.Collection("execution_components"), historyTasks: &historyTaskRecords{shards: shards, tasks: db.Collection("history_tasks")}}
	state := &persistencespb.WorkflowExecutionState{RunId: "run", CreateRequestId: "request", State: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING}
	blob, err := serialization.NewSerializer().WorkflowExecutionStateToBlob(state)
	require.NoError(t, err)
	info := persistence.NewDataBlob([]byte("info"), "Proto3")
	req := &persistence.InternalCreateWorkflowExecutionRequest{ShardID: 1, RangeID: 10, NewWorkflowSnapshot: persistence.InternalWorkflowSnapshot{NamespaceID: "ns", WorkflowID: "wf", RunID: "run", ExecutionState: state, ExecutionStateBlob: blob, ExecutionInfoBlob: info, Tasks: map[tasks.Category][]persistence.InternalHistoryTask{tasks.CategoryTransfer: {{Key: tasks.NewImmediateKey(5), Blob: info}}}}}
	_, err = store.CreateWorkflowExecution(ctx, req)
	require.NoError(t, err)
	current, err := store.GetCurrentExecution(ctx, &persistence.GetCurrentExecutionRequest{ShardID: 1, NamespaceID: "ns", WorkflowID: "wf"})
	require.NoError(t, err)
	require.Equal(t, "run", current.RunID)
	got, err := store.GetWorkflowExecution(ctx, &persistence.GetWorkflowExecutionRequest{ShardID: 1, NamespaceID: "ns", WorkflowID: "wf", RunID: "run"})
	require.NoError(t, err)
	require.Equal(t, info, got.State.ExecutionInfo)
	count, err := db.Collection("history_tasks").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	req.NewWorkflowSnapshot.WorkflowID = "other"
	req.NewWorkflowSnapshot.Tasks = map[tasks.Category][]persistence.InternalHistoryTask{tasks.CategoryTransfer: {{Key: tasks.NewImmediateKey(6)}}}
	_, err = store.CreateWorkflowExecution(ctx, req)
	require.Error(t, err)
	count, err = db.Collection("current_executions").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	count, err = db.Collection("workflow_executions").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	req.NewWorkflowSnapshot.WorkflowID = "wf"
	req.NewWorkflowSnapshot.Tasks = nil
	req.NewWorkflowSnapshot.RunID = "run2"
	req.NewWorkflowSnapshot.ExecutionState = &persistencespb.WorkflowExecutionState{RunId: "run2", State: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING}
	req.NewWorkflowSnapshot.ExecutionStateBlob, err = serialization.NewSerializer().WorkflowExecutionStateToBlob(req.NewWorkflowSnapshot.ExecutionState)
	require.NoError(t, err)
	_, err = store.CreateWorkflowExecution(ctx, req)
	require.ErrorAs(t, err, new(*persistence.CurrentWorkflowConditionFailedError))
	req.Mode = persistence.CreateWorkflowModeUpdateCurrent
	req.PreviousRunID = "run"
	_, err = store.CreateWorkflowExecution(ctx, req)
	require.ErrorAs(t, err, new(*persistence.CurrentWorkflowConditionFailedError))
	req.Mode = persistence.CreateWorkflowModeBypassCurrent
	_, err = store.CreateWorkflowExecution(ctx, req)
	require.NoError(t, err)
	current, err = store.GetCurrentExecution(ctx, &persistence.GetCurrentExecutionRequest{ShardID: 1, NamespaceID: "ns", WorkflowID: "wf"})
	require.NoError(t, err)
	require.Equal(t, "run", current.RunID)
	// A completed current run with a matching version can be replaced.
	_, err = store.current.UpdateOne(ctx, bson.D{{Key: "_id", Value: currentExecutionKey{ShardID: 1, NamespaceID: "ns", WorkflowID: "wf"}}}, bson.D{{Key: "$set", Value: bson.D{{Key: "state", Value: enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED}, {Key: "last_write_version", Value: int64(42)}}}})
	require.NoError(t, err)
	req.Mode = persistence.CreateWorkflowModeUpdateCurrent
	req.PreviousLastWriteVersion = 41
	_, err = store.CreateWorkflowExecution(ctx, req)
	require.ErrorAs(t, err, new(*persistence.CurrentWorkflowConditionFailedError))
	req.PreviousLastWriteVersion = 42
	req.NewWorkflowSnapshot.RunID = "run3"
	req.NewWorkflowSnapshot.ExecutionState = &persistencespb.WorkflowExecutionState{RunId: "run3", State: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING}
	req.NewWorkflowSnapshot.ExecutionStateBlob, err = serialization.NewSerializer().WorkflowExecutionStateToBlob(req.NewWorkflowSnapshot.ExecutionState)
	require.NoError(t, err)
	_, err = store.CreateWorkflowExecution(ctx, req)
	require.NoError(t, err)
	current, err = store.GetCurrentExecution(ctx, &persistence.GetCurrentExecutionRequest{ShardID: 1, NamespaceID: "ns", WorkflowID: "wf"})
	require.NoError(t, err)
	require.Equal(t, "run3", current.RunID)
	// Competing creates must not both install a current run.
	raceResults := make(chan error, 2)
	for _, runID := range []string{"race1", "race2"} {
		raceState := &persistencespb.WorkflowExecutionState{RunId: runID, State: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING}
		raceBlob, err := serialization.NewSerializer().WorkflowExecutionStateToBlob(raceState)
		require.NoError(t, err)
		raceReq := &persistence.InternalCreateWorkflowExecutionRequest{ShardID: 1, RangeID: 10, NewWorkflowSnapshot: persistence.InternalWorkflowSnapshot{NamespaceID: "ns", WorkflowID: "race", RunID: runID, ExecutionState: raceState, ExecutionStateBlob: raceBlob, ExecutionInfoBlob: info}}
		go func() { _, err := store.CreateWorkflowExecution(ctx, raceReq); raceResults <- err }()
	}
	successes := 0
	for range 2 {
		err := <-raceResults
		if err == nil {
			successes++
		} else {
			require.ErrorAs(t, err, new(*persistence.CurrentWorkflowConditionFailedError))
		}
	}
	require.Equal(t, 1, successes)
	req.RangeID = 9
	_, err = store.CreateWorkflowExecution(ctx, req)
	require.ErrorAs(t, err, new(*persistence.ShardOwnershipLostError))
}
