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
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/persistence"
)

func TestCurrentExecutionRead(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_current_test_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	store := &executionRecords{current: db.Collection("current_executions")}
	req := &persistence.GetCurrentExecutionRequest{ShardID: 1, NamespaceID: "namespace", WorkflowID: "workflow"}
	_, err = store.GetCurrentExecution(ctx, req)
	require.ErrorAs(t, err, new(*serviceerror.NotFound))
	doc := currentExecutionDocument{ID: currentExecutionKey{ShardID: 1, NamespaceID: "namespace", WorkflowID: "workflow"}, RunID: "run", CreateRequestID: "request", State: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING}
	_, err = store.current.InsertOne(ctx, doc)
	require.NoError(t, err)
	got, err := store.GetCurrentExecution(ctx, req)
	require.NoError(t, err)
	require.Equal(t, &persistence.InternalGetCurrentExecutionResponse{RunID: "run", ExecutionState: &persistencespb.WorkflowExecutionState{CreateRequestId: "request", State: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING}}, got)
	req.ShardID = 2
	_, err = store.GetCurrentExecution(ctx, req)
	require.ErrorAs(t, err, new(*serviceerror.NotFound))
}
