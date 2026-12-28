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
