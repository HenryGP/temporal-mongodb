//go:build integration

package mongodb

import (
	"context"
	"fmt"
	"math"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/persistence/visibility/store"
	"go.temporal.io/server/common/searchattribute"
)

const visibilityOperationalDocuments = 10000

func TestMongoVisibilityOperationalStats(t *testing.T) {
	client, database, visibilityStore := newMongoVisibilityOperationalFixture(t, visibilityOperationalDocuments)
	defer visibilityStore.Close()
	defer func() { require.NoError(t, client.Disconnect(context.Background())) }()
	ctx := t.Context()

	orderedPlan := explainVisibilityFind(t, ctx, database,
		bson.M{"namespace_id": "ns-visibility-load"},
		bson.D{{Key: "sort_close_time", Value: -1}, {Key: "start_time", Value: -1}, {Key: "run_id", Value: 1}},
	)
	orderedIndexes := visibilityPlanIndexNames(orderedPlan)
	require.Contains(t, orderedIndexes, "visibility_execution_order")

	customPlan := explainVisibilityFind(t, ctx, database,
		bson.M{"namespace_id": "ns-visibility-load", "search_attributes.Keyword01": "tenant-042"}, nil,
	)
	customIndexes := visibilityPlanIndexNames(customPlan)
	require.Contains(t, customIndexes, "visibility_search_attributes_wildcard")

	textPlan := explainVisibilityFind(t, ctx, database,
		bson.M{"namespace_id": "ns-visibility-load", "search_attributes.Text01": bson.M{"$regex": "description tenant-042", "$options": "i"}}, nil,
	)
	textIndexes := visibilityPlanIndexNames(textPlan)

	require.NoError(t, flushVisibilityStorageStats(ctx, database))
	before := visibilityCollectionStats(t, ctx, database)
	t.Logf("visibility collection before growth: count=%d size=%d indexSize=%d indexSizes=%v",
		visibilityStatInt64(before, "count"), visibilityStatInt64(before, "size"), visibilityStatInt64(before, "totalIndexSize"), before["indexSizes"])
	provider := searchattribute.NewTestProvider()
	typeMap, err := provider.GetSearchAttributes("visibility_growth", false)
	require.NoError(t, err)
	for i := 0; i < 1000; i++ {
		attributes, encodeErr := searchattribute.Encode(map[string]any{"Keyword01": fmt.Sprintf("growth-tenant-%04d", i)}, &typeMap)
		require.NoError(t, encodeErr)
		request := &store.InternalVisibilityRequestBase{
			NamespaceID: "ns-visibility-growth", WorkflowID: fmt.Sprintf("growth-wf-%05d", i), RunID: fmt.Sprintf("growth-run-%05d", i),
			WorkflowTypeName: "growth", StartTime: time.Now().UTC(), ExecutionTime: time.Now().UTC(),
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, TaskID: int64(i + 1), SearchAttributes: attributes,
		}
		err := visibilityStore.UpsertWorkflowExecution(ctx, &store.InternalUpsertWorkflowExecutionRequest{InternalVisibilityRequestBase: request})
		require.NoError(t, err)
	}
	require.NoError(t, flushVisibilityStorageStats(ctx, database))
	after := visibilityCollectionStats(t, ctx, database)
	require.Greater(t, visibilityStatInt64(after, "totalIndexSize"), visibilityStatInt64(before, "totalIndexSize"))
	require.Greater(t, visibilityStatInt64(after, "size"), visibilityStatInt64(before, "size"))
	t.Logf("visibility explain (default order): indexes=%v executionStats=%v", orderedIndexes, orderedPlan["executionStats"])
	t.Logf("visibility explain (custom attribute): indexes=%v executionStats=%v", customIndexes, customPlan["executionStats"])
	t.Logf("visibility explain (analyzed text regex): indexes=%v executionStats=%v", textIndexes, textPlan["executionStats"])
	t.Logf("visibility collection growth for 1000 records: size=%d -> %d bytes; indexSize=%d -> %d bytes; indexSizes=%v",
		visibilityStatInt64(before, "size"), visibilityStatInt64(after, "size"),
		visibilityStatInt64(before, "totalIndexSize"), visibilityStatInt64(after, "totalIndexSize"), after["indexSizes"])
}

func BenchmarkMongoVisibilityQueries(b *testing.B) {
	client, _, visibilityStore := newMongoVisibilityOperationalFixture(b, visibilityOperationalDocuments)
	defer visibilityStore.Close()
	defer func() { _ = client.Disconnect(context.Background()) }()

	request := &manager.ListWorkflowExecutionsRequestV2{
		Namespace: namespace.Name("visibility-load"), NamespaceID: namespace.ID("ns-visibility-load"),
		Query:    "WorkflowType = 'benchmark-workflow' AND Keyword01 = 'tenant-042' AND ExecutionStatus = 'WORKFLOW_EXECUTION_STATUS_COMPLETED'",
		PageSize: 100,
	}
	b.ReportMetric(visibilityOperationalDocuments, "documents")
	b.Run("List", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := visibilityStore.ListWorkflowExecutions(b.Context(), request); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Count", func(b *testing.B) {
		countRequest := &manager.CountWorkflowExecutionsRequest{
			Namespace: request.Namespace, NamespaceID: request.NamespaceID, Query: request.Query,
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := visibilityStore.CountWorkflowExecutions(b.Context(), countRequest); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func newMongoVisibilityOperationalFixture(tb testing.TB, count int) (*mongo.Client, *mongo.Database, store.VisibilityStore) {
	tb.Helper()
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		tb.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := context.Background()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(tb, err)
	database := client.Database("temporal_visibility_ops_" + bson.NewObjectID().Hex())
	tb.Cleanup(func() { _ = database.Drop(context.Background()) })
	require.NoError(tb, InitializeSchema(ctx, database))
	visibilityStore, err := (&Factory{}).NewVisibilityStore(config.CustomDatastoreConfig{
		Name: "mongodb", IndexName: "temporal_visibility_ops",
		Options: map[string]any{"uri": uri, "database": database.Name()},
	}, searchattribute.NewTestProvider(), nil, nil, nil, nil, log.NewNoopLogger(), metrics.NoopMetricsHandler)
	require.NoError(tb, err)

	collection := database.Collection(visibilityCollectionName)
	for start := 0; start < count; start += 1000 {
		end := min(start+1000, count)
		documents := make([]any, 0, end-start)
		for i := start; i < end; i++ {
			status := enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
			if i%3 != 0 {
				status = enumspb.WORKFLOW_EXECUTION_STATUS_FAILED
			}
			documents = append(documents, visibilityRecord{
				NamespaceID: "ns-visibility-load", WorkflowID: fmt.Sprintf("bench-wf-%05d", i), RunID: fmt.Sprintf("bench-run-%05d", i),
				TypeName: "benchmark-workflow", StartTimeNanos: int64(1_750_000_000_000_000_000 + i*1_000_000),
				ExecutionTimeNanos: int64(1_750_000_000_000_000_000 + i*1_000_000),
				SortCloseTimeNanos: math.MaxInt64, Status: int32(status),
				TaskQueue: "visibility-benchmark", SearchAttributes: map[string]any{
					"Keyword01": fmt.Sprintf("tenant-%03d", i%100), "Text01": fmt.Sprintf("workflow description tenant-%03d", i%100),
					"Int01": int64(i % 1000), "Bool01": i%2 == 0,
				}, Version: 1,
			})
		}
		_, err := collection.InsertMany(ctx, documents, options.InsertMany().SetOrdered(false))
		require.NoError(tb, err)
	}
	return client, database, visibilityStore
}

func explainVisibilityFind(t *testing.T, ctx context.Context, database *mongo.Database, filter bson.M, sort bson.D) bson.M {
	t.Helper()
	find := bson.D{{Key: "find", Value: visibilityCollectionName}, {Key: "filter", Value: filter}}
	if len(sort) > 0 {
		find = append(find, bson.E{Key: "sort", Value: sort})
	}
	var result bson.M
	require.NoError(t, database.RunCommand(ctx, bson.D{
		{Key: "explain", Value: find}, {Key: "verbosity", Value: "executionStats"},
	}).Decode(&result))
	return result
}

func visibilityPlanIndexNames(value any) []string {
	indexes := make(map[string]struct{})
	var visit func(any)
	visit = func(value any) {
		switch current := value.(type) {
		case bson.M:
			for key, child := range current {
				if key == "indexName" {
					if name, ok := child.(string); ok {
						indexes[name] = struct{}{}
					}
				}
				visit(child)
			}
		case bson.D:
			for _, element := range current {
				if element.Key == "indexName" {
					if name, ok := element.Value.(string); ok {
						indexes[name] = struct{}{}
					}
				}
				visit(element.Value)
			}
		case bson.A:
			for _, child := range current {
				visit(child)
			}
		case []any:
			for _, child := range current {
				visit(child)
			}
		}
	}
	visit(value)
	result := make([]string, 0, len(indexes))
	for name := range indexes {
		result = append(result, name)
	}
	return result
}

func visibilityCollectionStats(t *testing.T, ctx context.Context, database *mongo.Database) bson.M {
	t.Helper()
	var stats bson.M
	require.NoError(t, database.RunCommand(ctx, bson.D{{Key: "collStats", Value: visibilityCollectionName}}).Decode(&stats))
	return stats
}

func flushVisibilityStorageStats(ctx context.Context, database *mongo.Database) error {
	return database.Client().Database("admin").RunCommand(ctx, bson.D{{Key: "fsync", Value: 1}}).Err()
}

func visibilityStatInt64(stats bson.M, key string) int64 {
	switch value := stats[key].(type) {
	case int32:
		return int64(value)
	case int64:
		return value
	case float64:
		return int64(value)
	default:
		return 0
	}
}
