//go:build integration

package mongodb

import (
	"context"
	"math"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/persistence"
)

func TestMatchingQueueRangeUpdates(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_matching_queue_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	store := &matchingQueueRecords{queues: db.Collection("matching_queues")}
	namespace := "00000000-0000-0000-0000-000000000001"
	blob := persistence.NewDataBlob([]byte("queue"), "Proto3")
	get := &persistence.InternalGetTaskQueueRequest{NamespaceID: namespace, TaskQueue: "queue", TaskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW}
	_, err = store.GetTaskQueue(ctx, get)
	require.ErrorAs(t, err, new(*serviceerror.NotFound))
	create := &persistence.InternalCreateTaskQueueRequest{NamespaceID: namespace, TaskQueue: "queue", TaskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, RangeID: 1, TaskQueueInfo: blob}
	require.NoError(t, store.CreateTaskQueue(ctx, create))
	require.ErrorAs(t, store.CreateTaskQueue(ctx, create), new(*persistence.ConditionFailedError))
	results := make(chan error, 2)
	for _, next := range []int64{2, 3} {
		go func() {
			_, err := store.UpdateTaskQueue(ctx, &persistence.InternalUpdateTaskQueueRequest{NamespaceID: namespace, TaskQueue: "queue", TaskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, PrevRangeID: 1, RangeID: next, TaskQueueInfo: blob})
			results <- err
		}()
	}
	success := 0
	for range 2 {
		err := <-results
		if err == nil {
			success++
		} else {
			require.ErrorAs(t, err, new(*persistence.ConditionFailedError))
		}
	}
	require.Equal(t, 1, success)
	got, err := store.GetTaskQueue(ctx, get)
	require.NoError(t, err)
	require.Contains(t, []int64{2, 3}, got.RangeID)
	require.Equal(t, blob, got.TaskQueueInfo)
	deleteReq := &persistence.DeleteTaskQueueRequest{TaskQueue: &persistence.TaskQueueKey{NamespaceID: namespace, TaskQueueName: "queue", TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW}, RangeID: 1}
	require.ErrorAs(t, store.DeleteTaskQueue(ctx, deleteReq), new(*persistence.ConditionFailedError))
	_, err = store.GetTaskQueue(ctx, get)
	require.NoError(t, err)
	deleteReq.RangeID = got.RangeID
	require.NoError(t, store.DeleteTaskQueue(ctx, deleteReq))
	require.ErrorAs(t, store.DeleteTaskQueue(ctx, deleteReq), new(*persistence.ConditionFailedError))
	_, err = store.GetTaskQueue(ctx, get)
	require.ErrorAs(t, err, new(*serviceerror.NotFound))
}

func TestMatchingQueueListing(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_matching_list_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	store := &matchingQueueRecords{queues: db.Collection("matching_queues")}
	namespace := "00000000-0000-0000-0000-000000000001"
	for i, name := range []string{"a", "b", "c"} {
		blob := persistence.NewDataBlob([]byte(name), "Proto3")
		require.NoError(t, store.CreateTaskQueue(ctx, &persistence.InternalCreateTaskQueueRequest{NamespaceID: namespace, TaskQueue: name, TaskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, RangeID: int64(i + 1), TaskQueueInfo: blob}))
	}
	var got []string
	var token []byte
	for {
		resp, err := store.ListTaskQueue(ctx, &persistence.ListTaskQueueRequest{PageSize: 2, PageToken: token})
		require.NoError(t, err)
		for _, item := range resp.Items {
			got = append(got, string(item.TaskQueue.GetData()))
		}
		token = resp.NextPageToken
		if len(token) == 0 {
			break
		}
	}
	require.Equal(t, []string{"a", "b", "c"}, got)
	_, err = store.ListTaskQueue(ctx, &persistence.ListTaskQueueRequest{PageSize: 2, PageToken: []byte("invalid")})
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
}

func TestMatchingTaskPersistence(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_matching_tasks_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	require.NoError(t, InitializeSchema(ctx, db))
	store := &matchingQueueRecords{queues: db.Collection("matching_queues"), tasks: db.Collection("matching_tasks")}
	namespace := "00000000-0000-0000-0000-000000000001"
	blob := persistence.NewDataBlob([]byte("task"), "Proto3")
	require.NoError(t, store.CreateTaskQueue(ctx, &persistence.InternalCreateTaskQueueRequest{NamespaceID: namespace, TaskQueue: "queue", TaskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, RangeID: 1, TaskQueueInfo: blob}))
	req := &persistence.InternalCreateTasksRequest{NamespaceID: namespace, TaskQueue: "queue", TaskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, RangeID: 1, Tasks: []*persistence.InternalCreateTask{{TaskId: 1, Task: blob}, {TaskId: 2, Task: blob}, {TaskId: 3, Task: blob}}}
	_, err = store.CreateTasks(ctx, req)
	require.NoError(t, err)
	duplicate := *req
	duplicate.Tasks = []*persistence.InternalCreateTask{{TaskId: 4, Task: blob}, {TaskId: 1, Task: blob}}
	_, err = store.CreateTasks(ctx, &duplicate)
	require.Error(t, err)
	count, err := store.tasks.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.EqualValues(t, 3, count)
	var queue struct {
		WriteFence int64 `bson:"write_fence"`
	}
	require.NoError(t, store.queues.FindOne(ctx, bson.D{}).Decode(&queue))
	require.EqualValues(t, 1, queue.WriteFence)
	stale := *req
	stale.RangeID = 0
	stale.Tasks = []*persistence.InternalCreateTask{{TaskId: 4, Task: blob}}
	_, err = store.CreateTasks(ctx, &stale)
	require.ErrorAs(t, err, new(*persistence.ConditionFailedError))
	query := &persistence.GetTasksRequest{NamespaceID: namespace, TaskQueue: "queue", TaskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, InclusiveMinTaskID: 0, ExclusiveMaxTaskID: 10, PageSize: 2}
	page, err := store.GetTasks(ctx, query)
	require.NoError(t, err)
	require.Len(t, page.Tasks, 2)
	require.NotEmpty(t, page.NextPageToken)
	query.NextPageToken = page.NextPageToken
	page, err = store.GetTasks(ctx, query)
	require.NoError(t, err)
	require.Len(t, page.Tasks, 1)
	complete := &persistence.CompleteTasksLessThanRequest{NamespaceID: namespace, TaskQueueName: "queue", TaskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, ExclusiveMaxTaskID: 10, Limit: 2}
	deleted, err := store.CompleteTasksLessThan(ctx, complete)
	require.NoError(t, err)
	require.Equal(t, 2, deleted)
	deleted, err = store.CompleteTasksLessThan(ctx, complete)
	require.NoError(t, err)
	require.Equal(t, 1, deleted)
}

func TestMatchingUserDataTransactions(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_matching_user_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	require.NoError(t, InitializeSchema(ctx, db))
	store := &matchingQueueRecords{userData: db.Collection("matching_user_data")}
	ns := "00000000-0000-0000-0000-000000000001"
	blob := persistence.NewDataBlob([]byte("data"), "Proto3")
	applied := false
	req := &persistence.InternalUpdateTaskQueueUserDataRequest{NamespaceID: ns, Updates: map[string]*persistence.InternalSingleTaskQueueUserDataUpdate{"a": {UserData: blob, BuildIdsAdded: []string{"build"}, Applied: &applied}, "b": {UserData: blob, BuildIdsAdded: []string{"build"}}}}
	require.NoError(t, store.UpdateTaskQueueUserData(ctx, req))
	require.True(t, applied)
	names, err := store.GetTaskQueuesByBuildId(ctx, &persistence.GetTaskQueuesByBuildIdRequest{NamespaceID: ns, BuildID: "build"})
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, names)
	count, err := store.CountTaskQueuesByBuildId(ctx, &persistence.CountTaskQueuesByBuildIdRequest{NamespaceID: ns, BuildID: "build"})
	require.NoError(t, err)
	require.Equal(t, 2, count)
	conflict := false
	req.Updates["a"].Version = 1
	req.Updates["a"].BuildIdsRemoved = []string{"build"}
	req.Updates["a"].BuildIdsAdded = nil
	req.Updates["b"].Conflicting = &conflict
	err = store.UpdateTaskQueueUserData(ctx, req)
	require.ErrorAs(t, err, new(*persistence.ConditionFailedError))
	require.True(t, conflict)
	require.False(t, applied)
	got, err := store.GetTaskQueueUserData(ctx, &persistence.GetTaskQueueUserDataRequest{NamespaceID: ns, TaskQueue: "a"})
	require.NoError(t, err)
	require.EqualValues(t, 1, got.Version)
	names, err = store.GetTaskQueuesByBuildId(ctx, &persistence.GetTaskQueuesByBuildIdRequest{NamespaceID: ns, BuildID: "build"})
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, names)
	page, err := store.ListTaskQueueUserDataEntries(ctx, &persistence.ListTaskQueueUserDataEntriesRequest{NamespaceID: ns, PageSize: 1})
	require.NoError(t, err)
	require.Len(t, page.Entries, 1)
	require.Equal(t, "a", page.Entries[0].TaskQueue)
	page, err = store.ListTaskQueueUserDataEntries(ctx, &persistence.ListTaskQueueUserDataEntriesRequest{NamespaceID: ns, PageSize: 1, NextPageToken: page.NextPageToken})
	require.NoError(t, err)
	require.Len(t, page.Entries, 1)
	require.Equal(t, "b", page.Entries[0].TaskQueue)
}

func TestMatchingFactorySchemaReadiness(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_matching_factory_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	factory := (&Factory{}).NewFactory(config.CustomDatastoreConfig{Name: "mongodb", IndexName: "test", Options: map[string]any{"uri": uri, "database": db.Name()}}, nil, "test", nil, nil, nil)
	t.Cleanup(factory.Close)
	_, err = factory.NewTaskStore()
	require.ErrorContains(t, err, "matching schema is not ready")
	require.NoError(t, InitializeSchema(ctx, db))
	classic, err := factory.NewTaskStore()
	require.NoError(t, err)
	fair, err := factory.NewFairTaskStore()
	require.NoError(t, err)
	blob := persistence.NewDataBlob([]byte("data"), "Proto3")
	create := &persistence.InternalCreateTaskQueueRequest{NamespaceID: "00000000-0000-0000-0000-000000000001", TaskQueue: "queue", TaskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, RangeID: 1, TaskQueueInfo: blob}
	require.NoError(t, classic.CreateTaskQueue(ctx, create))
	require.NoError(t, fair.CreateTaskQueue(ctx, create))
	require.NoError(t, db.Collection("fair_matching_tasks").Indexes().DropOne(ctx, "fair_matching_task_order"))
	_, err = factory.NewFairTaskStore()
	require.ErrorContains(t, err, "fair_matching_task_order")
	_, err = factory.NewTaskStore()
	require.NoError(t, err)
}

func TestFairMatchingPaginationAtMaximumTaskID(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_fair_paging_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	require.NoError(t, InitializeSchema(ctx, db))
	store := &fairMatchingRecords{&matchingQueueRecords{queues: db.Collection("fair_matching_queues"), tasks: db.Collection("fair_matching_tasks")}}
	ns := "00000000-0000-0000-0000-000000000001"
	first := persistence.NewDataBlob([]byte("first"), "Proto3")
	second := persistence.NewDataBlob([]byte("second"), "Proto3")
	require.NoError(t, store.CreateTaskQueue(ctx, &persistence.InternalCreateTaskQueueRequest{NamespaceID: ns, TaskQueue: "q", TaskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, RangeID: 1, TaskQueueInfo: first}))
	_, err = store.CreateTasks(ctx, &persistence.InternalCreateTasksRequest{NamespaceID: ns, TaskQueue: "q", TaskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, RangeID: 1, Tasks: []*persistence.InternalCreateTask{{TaskPass: 1, TaskId: math.MaxInt64, Task: first}, {TaskPass: 2, TaskId: 1, Task: second}}})
	require.NoError(t, err)
	req := &persistence.GetTasksRequest{NamespaceID: ns, TaskQueue: "q", TaskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, InclusiveMinPass: 1, ExclusiveMaxTaskID: math.MaxInt64, PageSize: 1}
	page, err := store.GetTasks(ctx, req)
	require.NoError(t, err)
	require.Equal(t, []*commonpb.DataBlob{first}, page.Tasks)
	require.NotEmpty(t, page.NextPageToken)
	req.NextPageToken = page.NextPageToken
	page, err = store.GetTasks(ctx, req)
	require.NoError(t, err)
	require.Equal(t, []*commonpb.DataBlob{second}, page.Tasks)
}
