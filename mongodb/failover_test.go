//go:build integration

package mongodb

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
)

// This test steps down a primary. Run it only on an isolated disposable replica set.
func TestMongoPrimaryFailover(t *testing.T) {
	uri := os.Getenv("MONGODB_FAILOVER_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_FAILOVER_TEST_URI is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(uri).SetServerSelectionTimeout(45 * time.Second))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
	db := client.Database("temporal_failover_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { _ = db.Drop(context.Background()) })
	require.NoError(t, InitializeSchema(ctx, db))
	shards := db.Collection("shards")
	_, err = shards.InsertOne(ctx, shardDocument{ID: 1, RangeID: 10})
	require.NoError(t, err)
	records := &executionRecords{current: db.Collection("current_executions"), executions: db.Collection("workflow_executions"), components: db.Collection("execution_components"), historyTasks: &historyTaskRecords{shards: shards, tasks: db.Collection("history_tasks")}}
	state := &persistencespb.WorkflowExecutionState{RunId: "run", State: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING}
	stateBlob, err := serialization.NewSerializer().WorkflowExecutionStateToBlob(state)
	require.NoError(t, err)
	info := persistence.NewDataBlob([]byte("info"), "Proto3")
	_, err = records.CreateWorkflowExecution(ctx, &persistence.InternalCreateWorkflowExecutionRequest{ShardID: 1, RangeID: 10, NewWorkflowSnapshot: persistence.InternalWorkflowSnapshot{NamespaceID: "ns", WorkflowID: "wf", RunID: "run", ExecutionState: state, ExecutionStateBlob: stateBlob, ExecutionInfoBlob: info, NextEventID: 3}})
	require.NoError(t, err)
	var before struct {
		Me string `bson:"me"`
	}
	require.NoError(t, db.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&before))
	require.NotEmpty(t, before.Me)
	// The command can disconnect the client before returning; either outcome is expected.
	_ = client.Database("admin").RunCommand(ctx, bson.D{{Key: "replSetStepDown", Value: 15}, {Key: "force", Value: true}}).Err()
	update := &persistence.InternalUpdateWorkflowExecutionRequest{ShardID: 1, RangeID: 10, Mode: persistence.UpdateWorkflowModeUpdateCurrent, UpdateWorkflowMutation: persistence.InternalWorkflowMutation{NamespaceID: "ns", WorkflowID: "wf", RunID: "run", ExecutionState: state, ExecutionStateBlob: stateBlob, ExecutionInfoBlob: info, Condition: 3, NextEventID: 4}}
	require.NoError(t, records.UpdateWorkflowExecution(ctx, update))
	var after struct {
		Me string `bson:"me"`
	}
	require.NoError(t, db.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&after))
	require.NotEqual(t, before.Me, after.Me)
	got, err := records.GetWorkflowExecution(ctx, &persistence.GetWorkflowExecutionRequest{ShardID: 1, NamespaceID: "ns", WorkflowID: "wf", RunID: "run"})
	require.NoError(t, err)
	require.EqualValues(t, 4, got.State.NextEventID)
	update.RangeID = 9
	update.UpdateWorkflowMutation.Condition = 4
	require.ErrorAs(t, records.UpdateWorkflowExecution(ctx, update), new(*persistence.ShardOwnershipLostError))
}
