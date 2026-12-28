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
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/persistence/visibility/store"
	"go.temporal.io/server/common/searchattribute"
)

func TestMongoVisibilityStore(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	database := client.Database("temporal_visibility_test_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, database.Drop(context.Background())) })
	require.NoError(t, InitializeSchema(ctx, database))

	provider := searchattribute.NewTestProvider()
	typeMap, err := provider.GetSearchAttributes("temporal_visibility_test", false)
	require.NoError(t, err)
	searchAttributes, err := searchattribute.Encode(map[string]any{"Keyword01": "priority"}, &typeMap)
	require.NoError(t, err)
	factory := &Factory{}
	visibilityStore, err := factory.NewVisibilityStore(
		config.CustomDatastoreConfig{
			Name: "mongodb", IndexName: "temporal_visibility_test",
			Options: map[string]any{"uri": uri, "database": database.Name()},
		}, provider, nil, nil, nil, nil, log.NewNoopLogger(), metrics.NoopMetricsHandler,
	)
	require.NoError(t, err)
	t.Cleanup(visibilityStore.Close)

	startTime := time.Unix(1_750_000_000, 123_456_789).UTC()
	base := &store.InternalVisibilityRequestBase{
		NamespaceID:      "namespace-id",
		WorkflowID:       "workflow-id",
		RunID:            "run-id",
		WorkflowTypeName: "workflow-type",
		StartTime:        startTime,
		ExecutionTime:    startTime,
		Status:           enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		TaskID:           10,
		Memo:             &commonpb.DataBlob{Data: []byte("memo"), EncodingType: enumspb.ENCODING_TYPE_JSON},
		TaskQueue:        "task-queue",
		SearchAttributes: searchAttributes,
	}
	require.NoError(t, visibilityStore.RecordWorkflowExecutionStarted(ctx, &store.InternalRecordWorkflowExecutionStartedRequest{InternalVisibilityRequestBase: base}))
	closed := *base
	closed.TaskID = 11
	closed.Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	closeTime := startTime.Add(time.Minute)
	require.NoError(t, visibilityStore.RecordWorkflowExecutionClosed(ctx, &store.InternalRecordWorkflowExecutionClosedRequest{
		InternalVisibilityRequestBase: &closed,
		CloseTime:                     closeTime,
		HistoryLength:                 17,
		HistorySizeBytes:              2048,
		ExecutionDuration:             time.Minute,
		StateTransitionCount:          5,
	}))
	stale := *base
	stale.TaskID = 9
	stale.WorkflowTypeName = "stale-type"
	require.NoError(t, visibilityStore.UpsertWorkflowExecution(ctx, &store.InternalUpsertWorkflowExecutionRequest{InternalVisibilityRequestBase: &stale}))

	got, err := visibilityStore.GetWorkflowExecution(ctx, &manager.GetWorkflowExecutionRequest{NamespaceID: namespace.ID("namespace-id"), RunID: "run-id"})
	require.NoError(t, err)
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, got.Execution.Status)
	require.Equal(t, "workflow-type", got.Execution.TypeName)
	require.Equal(t, startTime, got.Execution.StartTime)
	require.Equal(t, closeTime, got.Execution.CloseTime)
	require.EqualValues(t, 17, got.Execution.HistoryLength)
	require.Equal(t, "memo", string(got.Execution.Memo.Data))
	require.NotNil(t, got.Execution.SearchAttributes)
	require.Contains(t, got.Execution.SearchAttributes.IndexedFields, "Keyword01")

	list, err := visibilityStore.ListWorkflowExecutions(ctx, &manager.ListWorkflowExecutionsRequestV2{
		Namespace: namespace.Name("test-namespace"), NamespaceID: namespace.ID("namespace-id"),
		Query: "WorkflowId = 'workflow-id'", PageSize: 1,
	})
	require.NoError(t, err)
	require.Len(t, list.Executions, 1)
	require.Contains(t, list.Executions[0].SearchAttributes.IndexedFields, "Keyword01")
	require.NotEmpty(t, list.NextPageToken)
	nextPage, err := visibilityStore.ListWorkflowExecutions(ctx, &manager.ListWorkflowExecutionsRequestV2{
		Namespace: namespace.Name("test-namespace"), NamespaceID: namespace.ID("namespace-id"),
		Query: "WorkflowId = 'workflow-id'", PageSize: 1, NextPageToken: list.NextPageToken,
	})
	require.NoError(t, err)
	require.Empty(t, nextPage.Executions)
	count, err := visibilityStore.CountWorkflowExecutions(ctx, &manager.CountWorkflowExecutionsRequest{
		Namespace: namespace.Name("test-namespace"), NamespaceID: namespace.ID("namespace-id"),
		Query: "ExecutionStatus = 'WORKFLOW_EXECUTION_STATUS_COMPLETED'",
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, count.Count)
	customCount, err := visibilityStore.CountWorkflowExecutions(ctx, &manager.CountWorkflowExecutionsRequest{
		Namespace: namespace.Name("test-namespace"), NamespaceID: namespace.ID("namespace-id"),
		Query: "Keyword01 = 'priority'",
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, customCount.Count)
	groupedCount, err := visibilityStore.CountWorkflowExecutions(ctx, &manager.CountWorkflowExecutionsRequest{
		Namespace: namespace.Name("test-namespace"), NamespaceID: namespace.ID("namespace-id"), Query: "group by ExecutionStatus",
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, groupedCount.Count)
	require.Len(t, groupedCount.Groups, 1)

	require.NoError(t, visibilityStore.DeleteWorkflowExecution(ctx, &manager.VisibilityDeleteWorkflowExecutionRequest{NamespaceID: namespace.ID("namespace-id"), RunID: "run-id"}))
	_, err = visibilityStore.GetWorkflowExecution(ctx, &manager.GetWorkflowExecutionRequest{NamespaceID: namespace.ID("namespace-id"), RunID: "run-id"})
	require.ErrorContains(t, err, "visibility execution not found")
}
