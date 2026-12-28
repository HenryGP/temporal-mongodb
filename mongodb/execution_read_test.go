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
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
)

func TestWorkflowExecutionRead(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_execution_read_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	store := &executionRecords{executions: db.Collection("workflow_executions"), components: db.Collection("execution_components")}
	req := &persistence.GetWorkflowExecutionRequest{ShardID: 1, NamespaceID: "namespace", WorkflowID: "workflow", RunID: "run"}
	_, err = store.GetWorkflowExecution(ctx, req)
	require.ErrorAs(t, err, new(*serviceerror.NotFound))
	key := executionKey{ShardID: 1, NamespaceID: "namespace", WorkflowID: "workflow", RunID: "run"}
	_, err = store.executions.InsertOne(ctx, executionDocument{ID: key, Info: &storedBlob{Data: []byte("info"), Encoding: "Proto3"}, State: &storedBlob{Data: []byte("state"), Encoding: "Proto3"}, NextEventID: 4, DBRecordVersion: 2})
	require.NoError(t, err)
	_, err = store.components.InsertOne(ctx, componentDocument{ID: componentKey{Execution: key, Kind: "activity", ID: "42"}, Data: &storedBlob{Data: []byte("activity"), Encoding: "Proto3"}})
	require.NoError(t, err)
	got, err := store.GetWorkflowExecution(ctx, req)
	require.NoError(t, err)
	require.Equal(t, int64(2), got.DBRecordVersion)
	require.Equal(t, int64(4), got.State.NextEventID)
	require.Equal(t, []byte("info"), got.State.ExecutionInfo.GetData())
	require.Equal(t, []byte("activity"), got.State.ActivityInfos[42].GetData())
}

func TestWorkflowSnapshotRoundTrip(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_snapshot_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	store := &executionRecords{executions: db.Collection("workflow_executions"), components: db.Collection("execution_components")}
	blob := persistence.NewDataBlob([]byte("data"), "Proto3")
	snapshot := &persistence.InternalWorkflowSnapshot{NamespaceID: "ns", WorkflowID: "wf", RunID: "run", ExecutionInfoBlob: blob, ExecutionStateBlob: blob, Checksum: blob, ActivityInfos: map[int64]*commonpb.DataBlob{7: blob}, TimerInfos: map[string]*commonpb.DataBlob{"timer": blob}, ChildExecutionInfos: map[int64]*commonpb.DataBlob{8: blob}, RequestCancelInfos: map[int64]*commonpb.DataBlob{9: blob}, SignalInfos: map[int64]*commonpb.DataBlob{10: blob}, ChasmNodes: map[string]persistence.InternalChasmNode{"node": {Metadata: blob, Data: blob}}, SignalRequestedIDs: map[string]struct{}{"signal": {}}, NextEventID: 9, DBRecordVersion: 3}
	session, err := client.StartSession()
	require.NoError(t, err)
	defer session.EndSession(ctx)
	_, err = session.WithTransaction(ctx, func(tx context.Context) (any, error) { return nil, store.insertWorkflowSnapshot(tx, 1, snapshot) })
	require.NoError(t, err)
	got, err := store.GetWorkflowExecution(ctx, &persistence.GetWorkflowExecutionRequest{ShardID: 1, NamespaceID: "ns", WorkflowID: "wf", RunID: "run"})
	require.NoError(t, err)
	require.Equal(t, blob, got.State.ActivityInfos[7])
	require.Equal(t, blob, got.State.TimerInfos["timer"])
	require.Equal(t, blob, got.State.ChildExecutionInfos[8])
	require.Equal(t, blob, got.State.RequestCancelInfos[9])
	require.Equal(t, blob, got.State.SignalInfos[10])
	require.Equal(t, persistence.InternalChasmNode{Metadata: blob, Data: blob}, got.State.ChasmNodes["node"])
	require.Equal(t, blob, got.State.Checksum)
	require.Equal(t, blob, got.State.ExecutionInfo)
	require.Equal(t, blob, got.State.ExecutionState)
	require.EqualValues(t, 3, got.DBRecordVersion)
	require.Equal(t, []string{"signal"}, got.State.SignalRequestedIDs)
	require.EqualValues(t, 9, got.State.NextEventID)
}

func TestWorkflowSnapshotDocumentSize(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_snapshot_size_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	store := &executionRecords{executions: db.Collection("workflow_executions"), components: db.Collection("execution_components")}
	for _, tc := range []struct {
		name    string
		size    int
		wantErr bool
	}{{"large", 15 << 20, false}, {"too large", 17 << 20, true}} {
		t.Run(tc.name, func(t *testing.T) {
			base := persistence.NewDataBlob([]byte("base"), "Proto3")
			big := persistence.NewDataBlob(make([]byte, tc.size), "Proto3")
			snapshot := &persistence.InternalWorkflowSnapshot{NamespaceID: "ns", WorkflowID: tc.name, RunID: "run", ExecutionInfoBlob: base, ExecutionStateBlob: base, ActivityInfos: map[int64]*commonpb.DataBlob{1: big}}
			session, err := client.StartSession()
			require.NoError(t, err)
			defer session.EndSession(ctx)
			_, err = session.WithTransaction(ctx, func(tx context.Context) (any, error) { return nil, store.insertWorkflowSnapshot(tx, 1, snapshot) })
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			count, err := store.executions.CountDocuments(ctx, bson.D{{Key: "_id.workflow_id", Value: tc.name}})
			require.NoError(t, err)
			if tc.wantErr {
				require.Zero(t, count)
			} else {
				require.EqualValues(t, 1, count)
			}
		})
	}
}
