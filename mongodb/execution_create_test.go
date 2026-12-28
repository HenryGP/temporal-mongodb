//go:build integration

package mongodb

import (
	"context"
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
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/primitives"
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

func TestCreateWorkflowHistoryAppends(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_create_history_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	require.NoError(t, InitializeSchema(ctx, db))
	shards := db.Collection("shards")
	_, err = shards.InsertOne(ctx, shardDocument{ID: 1, RangeID: 10})
	require.NoError(t, err)
	store := &executionRecords{current: db.Collection("current_executions"), executions: db.Collection("workflow_executions"), components: db.Collection("execution_components"), historyTasks: &historyTaskRecords{shards: shards, tasks: db.Collection("history_tasks")}, history: &historyRecords{nodes: db.Collection("history_nodes"), branches: db.Collection("history_branches")}}
	blob := persistence.NewDataBlob([]byte("data"), "Proto3")
	for _, tc := range []struct {
		name, branchID, workflow                   string
		invalidHistory, invalidTask, oversizedTree bool
	}{
		{name: "success", branchID: "00000000-0000-0000-0000-000000000001", workflow: "success"},
		{name: "history append fails", branchID: "00000000-0000-0000-0000-000000000002", workflow: "append-fails", invalidHistory: true},
		{name: "history storage fails", branchID: "00000000-0000-0000-0000-000000000004", workflow: "storage-fails", oversizedTree: true},
		{name: "creation rolls back after history append", branchID: "00000000-0000-0000-0000-000000000003", workflow: "transaction-fails", invalidTask: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := &persistencespb.WorkflowExecutionState{RunId: "run", State: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING}
			stateBlob, err := serialization.NewSerializer().WorkflowExecutionStateToBlob(state)
			require.NoError(t, err)
			branch := &persistencespb.HistoryBranch{TreeId: "10000000-0000-0000-0000-000000000000", BranchId: tc.branchID}
			event := &persistence.InternalAppendHistoryNodesRequest{ShardID: 1, BranchInfo: branch, IsNewBranch: true, TreeInfo: blob, Node: persistence.InternalHistoryNode{NodeID: 1, TransactionID: 7, Events: blob}}
			if tc.invalidHistory {
				event.TreeInfo = nil
			}
			if tc.oversizedTree {
				event.TreeInfo = persistence.NewDataBlob(make([]byte, 17<<20), "Proto3")
			}
			snapshot := persistence.InternalWorkflowSnapshot{NamespaceID: "ns", WorkflowID: tc.workflow, RunID: "run", ExecutionState: state, ExecutionStateBlob: stateBlob, ExecutionInfoBlob: blob}
			if tc.invalidTask {
				snapshot.Tasks = map[tasks.Category][]persistence.InternalHistoryTask{tasks.CategoryTransfer: {{Key: tasks.NewImmediateKey(7)}}}
			}
			req := &persistence.InternalCreateWorkflowExecutionRequest{ShardID: 1, RangeID: 10, NewWorkflowSnapshot: snapshot, NewWorkflowNewEvents: []*persistence.InternalAppendHistoryNodesRequest{event}}
			_, err = store.CreateWorkflowExecution(ctx, req)
			if tc.invalidHistory || tc.oversizedTree || tc.invalidTask {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			treeID, err := primitives.ParseUUID(branch.GetTreeId())
			require.NoError(t, err)
			branchID, err := primitives.ParseUUID(branch.GetBranchId())
			require.NoError(t, err)
			nodeKey := historyNodeKey{ShardID: 1, TreeID: treeID, BranchID: branchID, NodeID: 1, TransactionID: 7}
			nodeCount, err := store.history.nodes.CountDocuments(ctx, bson.D{{Key: "_id", Value: nodeKey}})
			require.NoError(t, err)
			branchCount, err := store.history.branches.CountDocuments(ctx, bson.D{{Key: "_id", Value: historyBranchKey{ShardID: 1, TreeID: treeID, BranchID: branchID}}})
			require.NoError(t, err)
			expectedHistory := int64(1)
			if tc.invalidHistory || tc.oversizedTree {
				expectedHistory = 0
			}
			require.Equal(t, expectedHistory, nodeCount)
			require.Equal(t, expectedHistory, branchCount)
			if expectedHistory == 1 {
				var stored struct {
					Data                  []byte `bson:"data"`
					Encoding              string `bson:"encoding"`
					PreviousTransactionID int64  `bson:"previous_transaction_id"`
				}
				require.NoError(t, store.history.nodes.FindOne(ctx, bson.D{{Key: "_id", Value: nodeKey}}).Decode(&stored))
				require.Equal(t, blob.GetData(), stored.Data)
				require.Equal(t, blob.GetEncodingType().String(), stored.Encoding)
			}
			_, err = store.GetCurrentExecution(ctx, &persistence.GetCurrentExecutionRequest{ShardID: 1, NamespaceID: "ns", WorkflowID: tc.workflow})
			if tc.invalidHistory || tc.oversizedTree || tc.invalidTask {
				require.ErrorAs(t, err, new(*serviceerror.NotFound))
			} else {
				require.NoError(t, err)
			}
			if tc.invalidTask {
				req.NewWorkflowSnapshot.Tasks = nil
				_, err = store.CreateWorkflowExecution(ctx, req)
				require.NoError(t, err)
				nodeCount, err = store.history.nodes.CountDocuments(ctx, bson.D{{Key: "_id", Value: nodeKey}})
				require.NoError(t, err)
				require.EqualValues(t, 1, nodeCount)
			}
		})
	}
}

func TestCreateWorkflowConditions(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_create_conditions_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	shards := db.Collection("shards")
	_, err = shards.InsertOne(ctx, shardDocument{ID: 1, RangeID: 10})
	require.NoError(t, err)
	store := &executionRecords{current: db.Collection("current_executions"), executions: db.Collection("workflow_executions"), components: db.Collection("execution_components"), historyTasks: &historyTaskRecords{shards: shards, tasks: db.Collection("history_tasks")}}
	blob := persistence.NewDataBlob([]byte("info"), "Proto3")
	for _, tc := range []struct {
		name            string
		mode            persistence.CreateWorkflowMode
		current         bool
		completed       bool
		previous        string
		previousVersion int64
		runID           string
		wantConflict    bool
	}{
		{name: "update current missing", mode: persistence.CreateWorkflowModeUpdateCurrent, runID: "new", wantConflict: true},
		{name: "update wrong run", mode: persistence.CreateWorkflowModeUpdateCurrent, current: true, completed: true, previous: "wrong", previousVersion: 5, runID: "new", wantConflict: true},
		{name: "update wrong version", mode: persistence.CreateWorkflowModeUpdateCurrent, current: true, completed: true, previous: "old", previousVersion: 4, runID: "new", wantConflict: true},
		{name: "update running", mode: persistence.CreateWorkflowModeUpdateCurrent, current: true, previous: "old", previousVersion: 5, runID: "new", wantConflict: true},
		{name: "update completed", mode: persistence.CreateWorkflowModeUpdateCurrent, current: true, completed: true, previous: "old", previousVersion: 5, runID: "new"},
		{name: "brand new conflicting run", mode: persistence.CreateWorkflowModeBrandNew, current: true, previous: "wrong", runID: "new", wantConflict: true},
		{name: "bypass current matching run", mode: persistence.CreateWorkflowModeBypassCurrent, current: true, runID: "old", wantConflict: true},
		{name: "bypass without current", mode: persistence.CreateWorkflowModeBypassCurrent, runID: "new"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workflow := tc.name
			if tc.current {
				state := enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING
				if tc.completed {
					state = enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED
				}
				oldState := &persistencespb.WorkflowExecutionState{RunId: "old", FirstExecutionRunId: "first", CreateRequestId: "request", State: state}
				stateBlob, err := serialization.NewSerializer().WorkflowExecutionStateToBlob(oldState)
				require.NoError(t, err)
				_, err = store.current.InsertOne(ctx, currentExecutionDocument{ID: currentExecutionKey{ShardID: 1, NamespaceID: "ns", WorkflowID: workflow}, RunID: "old", State: state, LastWriteVersion: 5, StateBlob: toStoredBlob(stateBlob)})
				require.NoError(t, err)
			}
			newState := &persistencespb.WorkflowExecutionState{RunId: tc.runID, State: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING}
			stateBlob, err := serialization.NewSerializer().WorkflowExecutionStateToBlob(newState)
			require.NoError(t, err)
			req := &persistence.InternalCreateWorkflowExecutionRequest{ShardID: 1, RangeID: 10, Mode: tc.mode, PreviousRunID: tc.previous, PreviousLastWriteVersion: tc.previousVersion, NewWorkflowSnapshot: persistence.InternalWorkflowSnapshot{NamespaceID: "ns", WorkflowID: workflow, RunID: tc.runID, ExecutionState: newState, ExecutionStateBlob: stateBlob, ExecutionInfoBlob: blob}}
			_, err = store.CreateWorkflowExecution(ctx, req)
			if tc.wantConflict {
				var conflict *persistence.CurrentWorkflowConditionFailedError
				require.ErrorAs(t, err, &conflict)
				if tc.current {
					require.Equal(t, "old", conflict.RunID)
					require.Equal(t, "first", conflict.FirstExecutionRunID)
					require.EqualValues(t, 5, conflict.LastWriteVersion)
				}
				count, err := store.executions.CountDocuments(ctx, bson.D{{Key: "_id.workflow_id", Value: workflow}})
				require.NoError(t, err)
				require.Zero(t, count)
				return
			}
			require.NoError(t, err)
			if tc.mode == persistence.CreateWorkflowModeBypassCurrent {
				_, duplicateErr := store.CreateWorkflowExecution(ctx, req)
				require.ErrorAs(t, duplicateErr, new(*persistence.WorkflowConditionFailedError))
				count, err := store.executions.CountDocuments(ctx, bson.D{{Key: "_id.workflow_id", Value: workflow}})
				require.NoError(t, err)
				require.EqualValues(t, 1, count)
			}
			current, err := store.GetCurrentExecution(ctx, &persistence.GetCurrentExecutionRequest{ShardID: 1, NamespaceID: "ns", WorkflowID: workflow})
			if tc.mode == persistence.CreateWorkflowModeBypassCurrent {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.runID, current.RunID)
			}
		})
	}
}

func TestCreateWorkflowShardTransfer(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_create_transfer_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	_, err = db.Collection("shards").InsertOne(ctx, shardDocument{ID: 1, RangeID: 10})
	require.NoError(t, err)
	reached := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
		if e.DatabaseName == db.Name() && e.CommandName == "update" && e.Command.Lookup("update").StringValue() == "shards" {
			once.Do(func() {
				close(reached)
				select {
				case <-release:
				case <-ctx.Done():
				}
			})
		}
	}}
	guardedClient, err := mongo.Connect(options.Client().ApplyURI(uri).SetMonitor(monitor))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, guardedClient.Disconnect(context.Background())) })
	guardedDB := guardedClient.Database(db.Name())
	store := &executionRecords{current: guardedDB.Collection("current_executions"), executions: guardedDB.Collection("workflow_executions"), components: guardedDB.Collection("execution_components"), historyTasks: &historyTaskRecords{shards: guardedDB.Collection("shards"), tasks: guardedDB.Collection("history_tasks")}}
	state := &persistencespb.WorkflowExecutionState{RunId: "run", State: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING}
	blob, err := serialization.NewSerializer().WorkflowExecutionStateToBlob(state)
	require.NoError(t, err)
	req := &persistence.InternalCreateWorkflowExecutionRequest{ShardID: 1, RangeID: 10, NewWorkflowSnapshot: persistence.InternalWorkflowSnapshot{NamespaceID: "ns", WorkflowID: "wf", RunID: "run", ExecutionState: state, ExecutionStateBlob: blob, ExecutionInfoBlob: persistence.NewDataBlob([]byte("info"), "Proto3")}}
	result := make(chan error, 1)
	go func() { _, err := store.CreateWorkflowExecution(ctx, req); result <- err }()
	select {
	case <-reached:
	case err := <-result:
		t.Fatalf("creation failed before shard check: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, err = db.Collection("shards").UpdateOne(ctx, bson.D{{Key: "_id", Value: int32(1)}}, bson.D{{Key: "$set", Value: bson.D{{Key: "range_id", Value: int64(11)}}}})
	require.NoError(t, err)
	close(release)
	require.ErrorAs(t, <-result, new(*persistence.ShardOwnershipLostError))
	for _, name := range []string{"current_executions", "workflow_executions", "execution_components", "history_tasks"} {
		count, err := db.Collection(name).CountDocuments(ctx, bson.D{})
		require.NoError(t, err)
		require.Zero(t, count)
	}
}

func TestCreateWorkflowUnknownCommitResult(t *testing.T) {
	uri := os.Getenv("MONGODB_FAILPOINT_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_FAILPOINT_TEST_URI is not set; requires an isolated mongod with test commands enabled")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var commits atomic.Int32
	monitor := &event.CommandMonitor{Started: func(_ context.Context, e *event.CommandStartedEvent) {
		if e.CommandName == "commitTransaction" {
			commits.Add(1)
		}
	}}
	client, err := mongo.Connect(options.Client().ApplyURI(uri).SetMonitor(monitor))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_create_commit_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	_, err = db.Collection("shards").InsertOne(ctx, shardDocument{ID: 1, RangeID: 10})
	require.NoError(t, err)
	store := &executionRecords{current: db.Collection("current_executions"), executions: db.Collection("workflow_executions"), components: db.Collection("execution_components"), historyTasks: &historyTaskRecords{shards: db.Collection("shards"), tasks: db.Collection("history_tasks")}}
	state := &persistencespb.WorkflowExecutionState{RunId: "run", State: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING}
	blob, err := serialization.NewSerializer().WorkflowExecutionStateToBlob(state)
	require.NoError(t, err)
	info := persistence.NewDataBlob([]byte("info"), "Proto3")
	req := &persistence.InternalCreateWorkflowExecutionRequest{ShardID: 1, RangeID: 10, NewWorkflowSnapshot: persistence.InternalWorkflowSnapshot{NamespaceID: "ns", WorkflowID: "wf", RunID: "run", ExecutionState: state, ExecutionStateBlob: blob, ExecutionInfoBlob: info, Tasks: map[tasks.Category][]persistence.InternalHistoryTask{tasks.CategoryTransfer: {{Key: tasks.NewImmediateKey(5), Blob: info}}}}}
	admin := client.Database("admin")
	err = admin.RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: bson.D{{Key: "times", Value: 1}}}, {Key: "data", Value: bson.D{{Key: "failCommands", Value: bson.A{"commitTransaction"}}, {Key: "errorCode", Value: 91}, {Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}}}).Err()
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, admin.RunCommand(context.Background(), bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}}).Err())
	})
	_, err = store.CreateWorkflowExecution(ctx, req)
	require.NoError(t, err)
	require.GreaterOrEqual(t, commits.Load(), int32(2))
	for _, name := range []string{"current_executions", "workflow_executions", "history_tasks"} {
		count, err := db.Collection(name).CountDocuments(ctx, bson.D{})
		require.NoError(t, err)
		require.EqualValues(t, 1, count)
	}
}
