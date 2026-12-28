//go:build integration

package mongodb

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/persistence/visibility/store"
	"go.temporal.io/server/common/searchattribute"
)

// This test steps down a primary. Run it only on an isolated disposable replica set.
func TestMongoPrimaryFailover(t *testing.T) {
	uri := os.Getenv("MONGODB_FAILOVER_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_FAILOVER_TEST_URI is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	commitStarted := make(chan struct{}, 16)
	var commitCommands atomic.Int64
	monitor := &event.CommandMonitor{Started: func(_ context.Context, command *event.CommandStartedEvent) {
		if command.CommandName == "commitTransaction" {
			commitCommands.Add(1)
			select {
			case commitStarted <- struct{}{}:
			default:
			}
		}
	}}
	client, err := mongo.Connect(options.Client().ApplyURI(uri).SetServerSelectionTimeout(45 * time.Second).SetMonitor(monitor))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
	db := client.Database("temporal_failover_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { _ = db.Drop(context.Background()) })
	require.NoError(t, InitializeSchema(ctx, db))
	visibilityStore, err := (&Factory{}).NewVisibilityStore(config.CustomDatastoreConfig{
		Name: "mongodb", IndexName: "temporal_failover_visibility",
		Options: map[string]any{"uri": uri, "database": db.Name()},
	}, searchattribute.NewTestProvider(), nil, nil, nil, nil, log.NewNoopLogger(), metrics.NoopMetricsHandler)
	require.NoError(t, err)
	t.Cleanup(visibilityStore.Close)

	// Inject a write-concern error and exercise idempotent replay regardless of
	// whether the original command's outcome is visible to the caller.
	admin := client.Database("admin")
	require.NoError(t, admin.RunCommand(ctx, bson.D{
		{Key: "configureFailPoint", Value: "failCommand"},
		{Key: "mode", Value: bson.D{{Key: "times", Value: 1}}},
		{Key: "data", Value: bson.D{
			{Key: "failCommands", Value: bson.A{"update"}},
			{Key: "writeConcernError", Value: bson.D{{Key: "code", Value: int32(64)}, {Key: "errmsg", Value: "injected ambiguous write concern result"}}},
		}},
	}).Err())
	t.Cleanup(func() {
		_ = admin.RunCommand(context.Background(), bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}}).Err()
	})
	ambiguous := &store.InternalVisibilityRequestBase{
		NamespaceID: "ns-ambiguous", WorkflowID: "wf-ambiguous", RunID: "run-ambiguous",
		WorkflowTypeName: "ambiguous", StartTime: time.Now().UTC(), ExecutionTime: time.Now().UTC(),
		Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, TaskID: 1,
	}
	ambiguousErr := visibilityStore.RecordWorkflowExecutionStarted(ctx, &store.InternalRecordWorkflowExecutionStartedRequest{InternalVisibilityRequestBase: ambiguous})
	require.Error(t, ambiguousErr, "the failpoint should return an ambiguous write-concern result")
	gotAmbiguous, err := visibilityStore.GetWorkflowExecution(ctx, &manager.GetWorkflowExecutionRequest{
		NamespaceID: namespace.ID(ambiguous.NamespaceID), RunID: ambiguous.RunID,
	})
	if err == nil {
		require.Equal(t, ambiguous.WorkflowID, gotAmbiguous.Execution.WorkflowID)
	} else {
		require.ErrorContains(t, err, "not found")
	}
	require.NoError(t, visibilityStore.RecordWorkflowExecutionStarted(ctx, &store.InternalRecordWorkflowExecutionStartedRequest{InternalVisibilityRequestBase: ambiguous}))
	gotAmbiguous, err = visibilityStore.GetWorkflowExecution(ctx, &manager.GetWorkflowExecutionRequest{
		NamespaceID: namespace.ID(ambiguous.NamespaceID), RunID: ambiguous.RunID,
	})
	require.NoError(t, err)
	require.Equal(t, ambiguous.WorkflowID, gotAmbiguous.Execution.WorkflowID)
	ambiguousCount, err := db.Collection(visibilityCollectionName).CountDocuments(ctx, bson.M{"namespace_id": ambiguous.NamespaceID, "run_id": ambiguous.RunID})
	require.NoError(t, err)
	require.EqualValues(t, 1, ambiguousCount)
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

	// Keep writes active while stepping down the primary. Any write rejected
	// during the election is replayed after the replacement primary is ready.
	const loadWorkers = 12
	const versionsPerWorker = 50
	startLoad := make(chan struct{})
	workerStarted := make(chan struct{}, loadWorkers)
	var wait sync.WaitGroup
	var failedWrites atomic.Int64
	for worker := 0; worker < loadWorkers; worker++ {
		wait.Add(1)
		go func(worker int) {
			defer wait.Done()
			<-startLoad
			workerStarted <- struct{}{}
			for version := int64(1); version <= versionsPerWorker; version++ {
				request := &store.InternalVisibilityRequestBase{
					NamespaceID: "ns-failover-load", WorkflowID: fmt.Sprintf("wf-load-%02d", worker), RunID: fmt.Sprintf("run-load-%02d", worker),
					WorkflowTypeName: fmt.Sprintf("worker-%02d-version-%02d", worker, version),
					StartTime:        time.Now().UTC(), ExecutionTime: time.Now().UTC(),
					Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, TaskID: version,
				}
				if writeErr := visibilityStore.UpsertWorkflowExecution(ctx, &store.InternalUpsertWorkflowExecutionRequest{InternalVisibilityRequestBase: request}); writeErr != nil {
					failedWrites.Add(1)
				}
				time.Sleep(3 * time.Millisecond)
			}
		}(worker)
	}
	close(startLoad)
	for worker := 0; worker < loadWorkers; worker++ {
		<-workerStarted
	}
	// Return an unknown commit result while workers are active, then step down
	// the primary as the transaction's commit retry is in flight.
	for {
		select {
		case <-commitStarted:
		default:
			goto commitEventsDrained
		}
	}
commitEventsDrained:
	commitBaseline := commitCommands.Load()
	require.NoError(t, admin.RunCommand(ctx, bson.D{
		{Key: "configureFailPoint", Value: "failCommand"},
		{Key: "mode", Value: bson.D{{Key: "times", Value: 1}}},
		{Key: "data", Value: bson.D{
			{Key: "failCommands", Value: bson.A{"commitTransaction"}},
			{Key: "errorCode", Value: int32(91)},
			{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}},
		}},
	}).Err())
	transactionUpdate := &persistence.InternalUpdateWorkflowExecutionRequest{
		ShardID: 1, RangeID: 10, Mode: persistence.UpdateWorkflowModeUpdateCurrent,
		UpdateWorkflowMutation: persistence.InternalWorkflowMutation{
			NamespaceID: "ns", WorkflowID: "wf", RunID: "run", ExecutionState: state,
			ExecutionStateBlob: stateBlob, ExecutionInfoBlob: info, Condition: 3, NextEventID: 4,
		},
	}
	transactionResult := make(chan error, 1)
	go func() { transactionResult <- records.UpdateWorkflowExecution(ctx, transactionUpdate) }()
	select {
	case <-commitStarted:
	case err := <-transactionResult:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// The command can disconnect the client before returning; either outcome is expected.
	_ = client.Database("admin").RunCommand(ctx, bson.D{{Key: "replSetStepDown", Value: 15}, {Key: "force", Value: true}}).Err()
	wait.Wait()
	select {
	case err := <-transactionResult:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	newPrimaryReady := false
	electionDeadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(electionDeadline) {
		var current struct {
			Me string `bson:"me"`
		}
		helloCtx, helloCancel := context.WithTimeout(ctx, 2*time.Second)
		helloErr := db.RunCommand(helloCtx, bson.D{{Key: "hello", Value: 1}}).Decode(&current)
		helloCancel()
		if helloErr == nil && current.Me != "" && current.Me != before.Me {
			newPrimaryReady = true
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	require.True(t, newPrimaryReady, "replica set did not elect a different primary")
	require.GreaterOrEqual(t, commitCommands.Load()-commitBaseline, int64(2), "unknown transaction commit result should trigger a commit retry")
	for worker := 0; worker < loadWorkers; worker++ {
		finalRequest := &store.InternalVisibilityRequestBase{
			NamespaceID: "ns-failover-load", WorkflowID: fmt.Sprintf("wf-load-%02d", worker), RunID: fmt.Sprintf("run-load-%02d", worker),
			WorkflowTypeName: fmt.Sprintf("worker-%02d-version-%02d", worker, versionsPerWorker),
			StartTime:        time.Now().UTC(), ExecutionTime: time.Now().UTC(),
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, TaskID: versionsPerWorker,
		}
		require.NoError(t, visibilityStore.UpsertWorkflowExecution(ctx, &store.InternalUpsertWorkflowExecutionRequest{InternalVisibilityRequestBase: finalRequest}))
		got, err := visibilityStore.GetWorkflowExecution(ctx, &manager.GetWorkflowExecutionRequest{
			NamespaceID: namespace.ID(finalRequest.NamespaceID), RunID: finalRequest.RunID,
		})
		require.NoError(t, err)
		require.Equal(t, finalRequest.WorkflowTypeName, got.Execution.TypeName)
	}
	t.Logf("visibility writes returned errors during primary election: %d", failedWrites.Load())
	update := &persistence.InternalUpdateWorkflowExecutionRequest{ShardID: 1, RangeID: 10, Mode: persistence.UpdateWorkflowModeUpdateCurrent, UpdateWorkflowMutation: persistence.InternalWorkflowMutation{NamespaceID: "ns", WorkflowID: "wf", RunID: "run", ExecutionState: state, ExecutionStateBlob: stateBlob, ExecutionInfoBlob: info, Condition: 4, NextEventID: 5}}
	require.NoError(t, records.UpdateWorkflowExecution(ctx, update))
	var after struct {
		Me string `bson:"me"`
	}
	require.NoError(t, db.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&after))
	require.NotEqual(t, before.Me, after.Me)
	got, err := records.GetWorkflowExecution(ctx, &persistence.GetWorkflowExecutionRequest{ShardID: 1, NamespaceID: "ns", WorkflowID: "wf", RunID: "run"})
	require.NoError(t, err)
	require.EqualValues(t, 5, got.State.NextEventID)
	update.RangeID = 9
	update.UpdateWorkflowMutation.Condition = 5
	require.ErrorAs(t, records.UpdateWorkflowExecution(ctx, update), new(*persistence.ShardOwnershipLostError))
}
