package mongodb

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/service/history/tasks"
)

func TestAddHistoryTasksFencesShard(t *testing.T) {
	t.Parallel()
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Disconnect(context.Background())) }()
	db := client.Database("temporal_history_tasks_test_" + bson.NewObjectID().Hex())
	defer func() { require.NoError(t, db.Drop(context.Background())) }()
	shards := &shardStore{collection: db.Collection("shards")}
	s := &historyTaskRecords{shards: db.Collection("shards"), tasks: db.Collection("history_tasks")}
	blob := &commonpb.DataBlob{Data: []byte("task"), EncodingType: enumspb.ENCODING_TYPE_PROTO3}
	_, err = shards.GetOrCreateShard(ctx, &persistence.InternalGetOrCreateShardRequest{ShardID: 1, CreateShardInfo: func() (int64, *commonpb.DataBlob, error) { return 7, blob, nil }})
	require.NoError(t, err)
	req := &persistence.InternalAddHistoryTasksRequest{ShardID: 1, RangeID: 7, Tasks: map[tasks.Category][]persistence.InternalHistoryTask{
		tasks.CategoryTransfer: {{Key: tasks.NewImmediateKey(10), Blob: blob}},
		tasks.CategoryTimer:    {{Key: tasks.NewKey(time.Unix(100, 123), 20), Blob: blob}},
	}}
	require.NoError(t, s.AddHistoryTasks(ctx, req))
	count, err := s.tasks.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.Equal(t, int64(2), count)
	// An existing task causes the entire transaction, including the fence write, to roll back.
	req.Tasks = map[tasks.Category][]persistence.InternalHistoryTask{
		tasks.CategoryTransfer: {{Key: tasks.NewImmediateKey(11), Blob: blob}, {Key: tasks.NewImmediateKey(10), Blob: blob}},
	}
	require.Error(t, s.AddHistoryTasks(ctx, req))
	count, err = s.tasks.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.Equal(t, int64(2), count)
	var shard struct {
		WriteFence int64 `bson:"write_fence"`
	}
	require.NoError(t, s.shards.FindOne(ctx, bson.D{{Key: "_id", Value: 1}}).Decode(&shard))
	require.Equal(t, int64(1), shard.WriteFence)
	require.NoError(t, db.CreateCollection(ctx, "fence_test"))
	locked := make(chan struct{})
	release := make(chan struct{})
	writeResult := make(chan error, 1)
	transferResult := make(chan error, 1)
	var notify sync.Once
	go func() {
		writeResult <- s.withShardWrite(ctx, 1, 7, func(tx context.Context) error {
			notify.Do(func() { close(locked) })
			<-release
			_, err := db.Collection("fence_test").InsertOne(tx, bson.D{{Key: "_id", Value: "guarded"}})
			return err
		})
	}()
	select {
	case <-locked:
	case err := <-writeResult:
		t.Fatalf("guarded write failed before obtaining shard fence: %v", err)
	case <-ctx.Done():
		t.Fatalf("waiting for shard fence: %v", ctx.Err())
	}
	go func() {
		transferResult <- shards.UpdateShard(ctx, &persistence.InternalUpdateShardRequest{ShardID: 1, PreviousRangeID: 7, RangeID: 8, ShardInfo: blob})
	}()
	close(release)
	require.NoError(t, <-writeResult)
	require.NoError(t, <-transferResult)
	require.NoError(t, db.Collection("fence_test").FindOne(ctx, bson.D{{Key: "_id", Value: "guarded"}}).Err())
	err = s.AddHistoryTasks(ctx, req)
	var lost *persistence.ShardOwnershipLostError
	require.ErrorAs(t, err, &lost)
	count, err = s.tasks.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.Equal(t, int64(2), count)
}

func TestHistoryTaskReadsAndCompletion(t *testing.T) {
	t.Parallel()
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Disconnect(context.Background())) }()
	db := client.Database("temporal_history_task_read_" + bson.NewObjectID().Hex())
	defer func() { require.NoError(t, db.Drop(context.Background())) }()
	require.NoError(t, InitializeSchema(ctx, db))
	shards := &shardStore{collection: db.Collection("shards")}
	s := &historyTaskRecords{shards: db.Collection("shards"), tasks: db.Collection("history_tasks")}
	blob := &commonpb.DataBlob{Data: []byte("task"), EncodingType: enumspb.ENCODING_TYPE_PROTO3}
	_, err = shards.GetOrCreateShard(ctx, &persistence.InternalGetOrCreateShardRequest{ShardID: 1, CreateShardInfo: func() (int64, *commonpb.DataBlob, error) { return 7, blob, nil }})
	require.NoError(t, err)
	when := time.Unix(100, 123).UTC()
	entries := map[tasks.Category][]persistence.InternalHistoryTask{
		tasks.CategoryTransfer: {{Key: tasks.NewImmediateKey(1), Blob: blob}, {Key: tasks.NewImmediateKey(2), Blob: blob}, {Key: tasks.NewImmediateKey(3), Blob: blob}},
		tasks.CategoryTimer:    {{Key: tasks.NewKey(when, 1), Blob: blob}, {Key: tasks.NewKey(when, 2), Blob: blob}, {Key: tasks.NewKey(when.Add(time.Nanosecond), 3), Blob: blob}},
	}
	require.NoError(t, s.AddHistoryTasks(ctx, &persistence.InternalAddHistoryTasksRequest{ShardID: 1, RangeID: 7, Tasks: entries}))
	for _, tc := range []struct {
		name     string
		category tasks.Category
		min, max tasks.Key
		want     []tasks.Key
	}{
		{"immediate", tasks.CategoryTransfer, tasks.NewImmediateKey(1), tasks.NewImmediateKey(4), []tasks.Key{tasks.NewImmediateKey(1), tasks.NewImmediateKey(2), tasks.NewImmediateKey(3)}},
		{"scheduled", tasks.CategoryTimer, tasks.NewKey(when, 0), tasks.NewKey(when.Add(time.Second), 0), []tasks.Key{tasks.NewKey(when, 1), tasks.NewKey(when, 2), tasks.NewKey(when.Add(time.Nanosecond), 3)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &persistence.GetHistoryTasksRequest{ShardID: 1, TaskCategory: tc.category, InclusiveMinTaskKey: tc.min, ExclusiveMaxTaskKey: tc.max, BatchSize: 1}
			var keys []tasks.Key
			for {
				page, err := s.GetHistoryTasks(ctx, req)
				require.NoError(t, err)
				for _, task := range page.Tasks {
					keys = append(keys, task.Key)
					require.Equal(t, blob, task.Blob)
				}
				if len(page.NextPageToken) == 0 {
					break
				}
				req.NextPageToken = page.NextPageToken
			}
			require.Equal(t, tc.want, keys)
		})
	}
	require.NoError(t, s.CompleteHistoryTask(ctx, &persistence.CompleteHistoryTaskRequest{ShardID: 1, TaskCategory: tasks.CategoryTimer, TaskKey: tasks.NewKey(when, 1), BestEffort: true}))
	require.NoError(t, s.CompleteHistoryTask(ctx, &persistence.CompleteHistoryTaskRequest{ShardID: 1, TaskCategory: tasks.CategoryTimer, TaskKey: tasks.NewKey(when, 1)}))
	require.NoError(t, s.CompleteHistoryTask(ctx, &persistence.CompleteHistoryTaskRequest{ShardID: 1, TaskCategory: tasks.CategoryTimer, TaskKey: tasks.NewKey(when, 1)}))
	require.NoError(t, s.RangeCompleteHistoryTasks(ctx, &persistence.RangeCompleteHistoryTasksRequest{ShardID: 1, TaskCategory: tasks.CategoryTransfer, InclusiveMinTaskKey: tasks.NewImmediateKey(2), ExclusiveMaxTaskKey: tasks.NewImmediateKey(4)}))
	count, err := s.tasks.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.Equal(t, int64(3), count)
	require.NoError(t, s.RangeCompleteHistoryTasks(ctx, &persistence.RangeCompleteHistoryTasksRequest{ShardID: 1, TaskCategory: tasks.CategoryTimer, InclusiveMinTaskKey: tasks.NewKey(when, 0), ExclusiveMaxTaskKey: tasks.NewKey(when.Add(time.Nanosecond), 0)}))
	remaining, err := s.GetHistoryTasks(ctx, &persistence.GetHistoryTasksRequest{ShardID: 1, TaskCategory: tasks.CategoryTimer, InclusiveMinTaskKey: tasks.NewKey(when, 0), ExclusiveMaxTaskKey: tasks.NewKey(when.Add(time.Second), 0), BatchSize: 10})
	require.NoError(t, err)
	require.Len(t, remaining.Tasks, 1)
	require.Equal(t, tasks.NewKey(when.Add(time.Nanosecond), 3), remaining.Tasks[0].Key)
	_, err = s.GetHistoryTasks(ctx, &persistence.GetHistoryTasksRequest{ShardID: 1, TaskCategory: tasks.CategoryTransfer, InclusiveMinTaskKey: tasks.NewImmediateKey(0), ExclusiveMaxTaskKey: tasks.NewImmediateKey(4), BatchSize: 1, NextPageToken: []byte("{}")})
	require.ErrorContains(t, err, "invalid history task page token")
}
