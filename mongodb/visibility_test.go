//go:build integration

package mongodb

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/visibilityservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/persistence/visibility/store"
	"go.temporal.io/server/common/searchattribute"
)

type visibilityTestSearchAttributesProvider struct {
	typeMap searchattribute.NameTypeMap
}

func (p visibilityTestSearchAttributesProvider) GetSearchAttributes(string, bool) (searchattribute.NameTypeMap, error) {
	return p.typeMap, nil
}

type visibilityTestChasmComponent struct{ chasm.UnimplementedComponent }

func (visibilityTestChasmComponent) LifecycleState(chasm.Context) chasm.LifecycleState {
	return chasm.LifecycleStateRunning
}

type visibilityTestChasmLibrary struct {
	chasm.UnimplementedLibrary
	component *chasm.RegistrableComponent
}

func (visibilityTestChasmLibrary) Name() string { return "VisibilityTest" }

func (l visibilityTestChasmLibrary) Components() []*chasm.RegistrableComponent {
	return []*chasm.RegistrableComponent{l.component}
}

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

func TestMongoVisibilityQueryConformance(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	database := client.Database("temporal_visibility_conformance_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, database.Drop(context.Background())) })
	require.NoError(t, InitializeSchema(ctx, database))

	typeMap := searchattribute.TestNameTypeMap()
	customTypes := typeMap.Custom()
	customTypes["CustomerTier"] = enumspb.INDEXED_VALUE_TYPE_KEYWORD
	customTypes["TemporalInt01"] = enumspb.INDEXED_VALUE_TYPE_INT
	typeMap = searchattribute.NewNameTypeMap(customTypes)
	provider := visibilityTestSearchAttributesProvider{typeMap: typeMap}
	chasmRegistry := chasm.NewRegistry(log.NewNoopLogger())
	chasmComponent := chasm.NewRegistrableComponent[*visibilityTestChasmComponent]("VisibilityTestComponent",
		chasm.WithSearchAttributes(chasm.NewSearchAttributeInt("ChasmCount", chasm.SearchAttributeFieldInt01)))
	require.NoError(t, chasmRegistry.Register(visibilityTestChasmLibrary{component: chasmComponent}))
	archetypeID, ok := chasmRegistry.ComponentIDByFqn("VisibilityTest.VisibilityTestComponent")
	require.True(t, ok)

	visibilityStore, err := (&Factory{}).NewVisibilityStore(config.CustomDatastoreConfig{
		Name: "mongodb", IndexName: "temporal_visibility_conformance",
		Options: map[string]any{"uri": uri, "database": database.Name()},
	}, provider, searchattribute.NewTestMapperProvider(&searchattribute.TestMapper{}), nil, chasmRegistry, nil, log.NewNoopLogger(), metrics.NoopMetricsHandler)
	require.NoError(t, err)
	t.Cleanup(visibilityStore.Close)

	baseTime := time.Date(2026, 2, 3, 4, 5, 6, 123456789, time.UTC)
	primaryAttrs, err := searchattribute.Encode(map[string]any{
		"Keyword01": "Priority-High", "KeywordList01": []string{"red", "blue"},
		"Text01": "shellow hello WORLD, x-ray", "Datetime01": baseTime,
		"Int01": int64(42), "Double01": 12.5, "Bool01": true,
		"CustomerTier": "gold", "TemporalInt01": int64(42),
	}, &typeMap)
	require.NoError(t, err)
	decoyAttrs, err := searchattribute.Encode(map[string]any{
		"Keyword01": "prioritize", "KeywordList01": []string{"green"},
		"Text01": "shellow only", "Datetime01": baseTime.Add(24 * time.Hour),
		"Int01": int64(7), "Double01": 2.5, "Bool01": false,
		"CustomerTier": "silver", "TemporalInt01": int64(7),
	}, &typeMap)
	require.NoError(t, err)

	primary := &store.InternalVisibilityRequestBase{
		NamespaceID: "ns-one", WorkflowID: "wf-primary", RunID: "run-primary",
		WorkflowTypeName: "worker", StartTime: baseTime, ExecutionTime: baseTime,
		Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, TaskID: 2,
		TaskQueue: "queue-primary", SearchAttributes: primaryAttrs,
	}
	require.NoError(t, visibilityStore.RecordWorkflowExecutionClosed(ctx, &store.InternalRecordWorkflowExecutionClosedRequest{
		InternalVisibilityRequestBase: primary, CloseTime: baseTime.Add(time.Hour),
	}))
	decoy := &store.InternalVisibilityRequestBase{
		NamespaceID: "ns-one", WorkflowID: "wf-decoy", RunID: "run-decoy",
		WorkflowTypeName: "timer", StartTime: baseTime.Add(2 * time.Hour), ExecutionTime: baseTime.Add(2 * time.Hour),
		Status: enumspb.WORKFLOW_EXECUTION_STATUS_FAILED, TaskID: 1,
		TaskQueue: "queue-decoy", SearchAttributes: decoyAttrs,
	}
	require.NoError(t, visibilityStore.RecordWorkflowExecutionStarted(ctx, &store.InternalRecordWorkflowExecutionStartedRequest{InternalVisibilityRequestBase: decoy}))
	crossNamespace := *decoy
	crossNamespace.NamespaceID, crossNamespace.WorkflowID, crossNamespace.RunID = "ns-two", "wf-cross", "run-cross"
	crossNamespace.WorkflowTypeName, crossNamespace.TaskQueue = "worker", "queue-primary"
	crossNamespace.TaskID = 3
	crossNamespace.SearchAttributes = primaryAttrs
	require.NoError(t, visibilityStore.RecordWorkflowExecutionStarted(ctx, &store.InternalRecordWorkflowExecutionStartedRequest{InternalVisibilityRequestBase: &crossNamespace}))
	chasmAttrs, err := searchattribute.Encode(map[string]any{
		"TemporalInt01": int64(42), "TemporalNamespaceDivision": strconv.Itoa(int(archetypeID)),
	}, &typeMap)
	require.NoError(t, err)
	chasmExecution := &store.InternalVisibilityRequestBase{
		NamespaceID: "ns-chasm", WorkflowID: "wf-chasm", RunID: "run-chasm",
		WorkflowTypeName: "chasm", StartTime: baseTime, ExecutionTime: baseTime,
		Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, TaskID: 1,
		TaskQueue: "queue-chasm", SearchAttributes: chasmAttrs,
	}
	require.NoError(t, visibilityStore.RecordWorkflowExecutionStarted(ctx, &store.InternalRecordWorkflowExecutionStartedRequest{InternalVisibilityRequestBase: chasmExecution}))

	listIDs := func(queryString string, namespaceID namespace.ID) []string {
		t.Helper()
		response, err := visibilityStore.ListWorkflowExecutions(ctx, &manager.ListWorkflowExecutionsRequestV2{
			Namespace: namespace.Name("test-namespace"), NamespaceID: namespaceID, Query: queryString, PageSize: 20,
		})
		require.NoError(t, err, queryString)
		ids := make([]string, len(response.Executions))
		for i, execution := range response.Executions {
			ids[i] = execution.WorkflowID
		}
		return ids
	}
	assertOne := func(queryString string) {
		t.Helper()
		require.Equal(t, []string{"wf-primary"}, listIDs(queryString, namespace.ID("ns-one")), queryString)
	}
	for _, queryString := range []string{
		"Keyword01 = 'Priority-High'",
		"Keyword01 STARTS_WITH 'Priority'",
		"Keyword01 STARTS_WITH 'Priority-'",
		"Keyword01 NOT STARTS_WITH 'prior'",
		"Keyword01 != 'prioritize'",
		"KeywordList01 = 'red'",
		"KeywordList01 IN ('red', 'blue')",
		"Text01 = 'hello'",
		"Text01 = 'world'",
		"Text01 = 'x-ray'",
		"Datetime01 = '2026-02-03T04:05:06.123456789Z'",
		"Datetime01 BETWEEN '2026-02-03T00:00:00Z' AND '2026-02-03T23:59:59Z'",
		"Int01 = 42",
		"Int01 > 40 AND Int01 < 50",
		"Int01 BETWEEN 40 AND 45",
		"Double01 >= 12.5",
		"Double01 IN (12.5, 99.0)",
		"Bool01 = true",
		"CustomerTier = 'gold'",
		"AliasForInt01 = 42",
		"ExecutionStatus = 'WORKFLOW_EXECUTION_STATUS_COMPLETED'",
		"WorkflowType = 'worker' AND TaskQueue = 'queue-primary'",
		"(Bool01 = true OR Int01 = 7) AND NOT CustomerTier = 'silver'",
	} {
		assertOne(queryString)
	}
	require.Equal(t, []string{"wf-decoy", "wf-primary"}, listIDs("Text01 IS NOT NULL", namespace.ID("ns-one")))
	require.Empty(t, listIDs("Text01 = 'hellow'", namespace.ID("ns-one")))
	require.Equal(t, []string{"wf-decoy"}, listIDs("Keyword01 NOT STARTS_WITH 'Priority'", namespace.ID("ns-one")))
	require.Equal(t, []string{"wf-decoy"}, listIDs("Keyword01 != 'Priority-High'", namespace.ID("ns-one")))
	require.Equal(t, []string{"wf-decoy"}, listIDs("Text01 != 'hello'", namespace.ID("ns-one")))
	require.Equal(t, []string{"wf-decoy"}, listIDs("KeywordList01 NOT IN ('red', 'blue')", namespace.ID("ns-one")))
	require.Equal(t, []string{"wf-decoy"}, listIDs("Datetime01 > '2026-02-03T12:00:00Z'", namespace.ID("ns-one")))
	require.Equal(t, []string{"wf-cross", "wf-primary"}, listIDs("CustomerTier = 'gold'", namespace.EmptyID))
	require.Empty(t, listIDs("Text02 IS NOT NULL", namespace.ID("ns-one")))
	require.Equal(t, []string{"wf-decoy", "wf-primary"}, listIDs("Text02 IS NULL", namespace.ID("ns-one")))

	count, err := visibilityStore.CountWorkflowExecutions(ctx, &manager.CountWorkflowExecutionsRequest{
		Namespace: namespace.Name("test-namespace"), NamespaceID: namespace.ID("ns-one"),
		Query: "CloseTime = '2026-02-03T05:05:06.123456789Z' AND HistoryLength = 0",
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, count.Count)

	grouped, err := visibilityStore.CountWorkflowExecutions(ctx, &manager.CountWorkflowExecutionsRequest{
		Namespace: namespace.Name("test-namespace"), NamespaceID: namespace.ID("ns-one"), Query: "GROUP BY ExecutionStatus",
	})
	require.NoError(t, err)
	require.Len(t, grouped.Groups, 2)
	require.EqualValues(t, 2, grouped.Count)
	adminStore, ok := visibilityStore.(store.AdminVisibilityStore)
	require.True(t, ok)
	require.NoError(t, adminStore.AddSearchAttributes(ctx, &manager.AddSearchAttributesRequest{
		SearchAttributes: map[string]enumspb.IndexedValueType{"CustomerTier": enumspb.INDEXED_VALUE_TYPE_KEYWORD},
	}))
	adminList, err := adminStore.AdminListExecutions(ctx, &adminservice.ListExecutionsRequest{Query: "WorkflowType = 'worker'", PageSize: 10})
	require.NoError(t, err)
	require.Len(t, adminList.Executions, 2)
	adminCount, err := adminStore.AdminCountExecutions(ctx, &adminservice.CountExecutionsRequest{Query: "CustomerTier = 'gold'"})
	require.NoError(t, err)
	require.EqualValues(t, 2, adminCount.Count)

	chasmList, err := visibilityStore.ListChasmExecutions(ctx, &visibilityservice.ListChasmExecutionsRequest{
		Namespace: "test-namespace", NamespaceId: "ns-chasm", ArchetypeId: archetypeID, Query: "ChasmCount = 42", PageSize: 10,
	})
	require.NoError(t, err)
	require.Len(t, chasmList.Executions, 1)
	chasmCount, err := visibilityStore.CountChasmExecutions(ctx, &visibilityservice.CountChasmExecutionsRequest{
		Namespace: "test-namespace", NamespaceId: "ns-chasm", ArchetypeId: archetypeID, Query: "ChasmCount = 42",
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, chasmCount.Count)

	_, err = visibilityStore.ListWorkflowExecutions(ctx, &manager.ListWorkflowExecutionsRequestV2{
		Namespace: namespace.Name("test-namespace"), NamespaceID: namespace.ID("ns-one"), Query: "Text01 LIKE 'foo'", PageSize: 10,
	})
	require.ErrorContains(t, err, "not supported")
	_, err = visibilityStore.ListWorkflowExecutions(ctx, &manager.ListWorkflowExecutionsRequestV2{
		Namespace: namespace.Name("test-namespace"), NamespaceID: namespace.ID("ns-one"), Query: "Keyword01 LIKE 'Priority'", PageSize: 10,
	})
	require.ErrorContains(t, err, "not supported")
	_, err = visibilityStore.ListWorkflowExecutions(ctx, &manager.ListWorkflowExecutionsRequestV2{
		Namespace: namespace.Name("test-namespace"), NamespaceID: namespace.ID("ns-one"), Query: "Datetime01 = 'not-a-date'", PageSize: 10,
	})
	require.ErrorContains(t, err, "parse datetime")
	_, err = visibilityStore.ListWorkflowExecutions(ctx, &manager.ListWorkflowExecutionsRequestV2{
		Namespace: namespace.Name("test-namespace"), NamespaceID: namespace.ID("ns-one"), Query: "WorkflowId = 'wf-primary' ORDER BY StartTime", PageSize: 10,
	})
	require.ErrorContains(t, err, "ORDER BY")
	_, err = visibilityStore.ListWorkflowExecutions(ctx, &manager.ListWorkflowExecutionsRequestV2{
		Namespace: namespace.Name("test-namespace"), NamespaceID: namespace.ID("ns-one"), Query: "WorkflowId = 'wf-primary'", PageSize: 0,
	})
	require.ErrorContains(t, err, "page size")
	_, err = visibilityStore.ListWorkflowExecutions(ctx, &manager.ListWorkflowExecutionsRequestV2{
		Namespace: namespace.Name("test-namespace"), NamespaceID: namespace.ID("ns-one"), Query: "WorkflowId = 'wf-primary'", PageSize: 10, NextPageToken: []byte("not-a-token"),
	})
	require.ErrorContains(t, err, "invalid visibility next page token")

	for i := 1; i <= 5; i++ {
		request := &store.InternalVisibilityRequestBase{
			NamespaceID: "ns-pages", WorkflowID: fmt.Sprintf("wf-page-%02d", i), RunID: fmt.Sprintf("page-%02d", i),
			WorkflowTypeName: "pagination", StartTime: baseTime, ExecutionTime: baseTime,
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, TaskID: int64(i),
		}
		require.NoError(t, visibilityStore.RecordWorkflowExecutionStarted(ctx, &store.InternalRecordWorkflowExecutionStartedRequest{InternalVisibilityRequestBase: request}))
	}
	var pageToken []byte
	var pagedIDs []string
	pageNumber := 0
	for {
		response, listErr := visibilityStore.ListWorkflowExecutions(ctx, &manager.ListWorkflowExecutionsRequestV2{
			Namespace: namespace.Name("test-namespace"), NamespaceID: namespace.ID("ns-pages"),
			Query: "WorkflowType = 'pagination'", PageSize: 2, NextPageToken: pageToken,
		})
		require.NoError(t, listErr)
		for _, execution := range response.Executions {
			pagedIDs = append(pagedIDs, execution.WorkflowID)
		}
		if pageNumber == 0 {
			concurrentPageRecord := &store.InternalVisibilityRequestBase{
				NamespaceID: "ns-pages", WorkflowID: "wf-page-concurrent", RunID: "page-02.5",
				WorkflowTypeName: "pagination", StartTime: baseTime, ExecutionTime: baseTime,
				Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, TaskID: 1,
			}
			require.NoError(t, visibilityStore.RecordWorkflowExecutionStarted(ctx, &store.InternalRecordWorkflowExecutionStartedRequest{InternalVisibilityRequestBase: concurrentPageRecord}))
		}
		pageNumber++
		if len(response.NextPageToken) == 0 {
			break
		}
		pageToken = response.NextPageToken
	}
	require.Len(t, pagedIDs, 6)
	seenPageIDs := make(map[string]bool, len(pagedIDs))
	for _, workflowID := range pagedIDs {
		require.False(t, seenPageIDs[workflowID], "duplicate workflow in paginated results: %s", workflowID)
		seenPageIDs[workflowID] = true
	}
	require.Contains(t, pagedIDs, "wf-page-concurrent")

	var wait sync.WaitGroup
	writeErrors := make(chan error, 24)
	for version := int64(1); version <= 24; version++ {
		wait.Add(1)
		go func(version int64) {
			defer wait.Done()
			request := &store.InternalVisibilityRequestBase{
				NamespaceID: "ns-concurrent", WorkflowID: "wf-concurrent", RunID: "run-concurrent",
				WorkflowTypeName: fmt.Sprintf("version-%02d", version), StartTime: baseTime, ExecutionTime: baseTime,
				Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, TaskID: version,
			}
			writeErrors <- visibilityStore.UpsertWorkflowExecution(ctx, &store.InternalUpsertWorkflowExecutionRequest{InternalVisibilityRequestBase: request})
		}(version)
	}
	wait.Wait()
	close(writeErrors)
	for writeErr := range writeErrors {
		require.NoError(t, writeErr)
	}
	concurrentResult, err := visibilityStore.GetWorkflowExecution(ctx, &manager.GetWorkflowExecutionRequest{
		NamespaceID: namespace.ID("ns-concurrent"), RunID: "run-concurrent",
	})
	require.NoError(t, err)
	require.Equal(t, "version-24", concurrentResult.Execution.TypeName)
}
