//go:build integration

package mongodb

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/service/history/tasks"
)

func TestExecutionScanAndReplicationDLQ(t *testing.T) {
	_, store := executionSuiteStores(t)
	s := store.(*executionStore)
	ctx := t.Context()
	blob := persistence.NewDataBlob([]byte("data"), "Proto3")
	for _, id := range []executionKey{{ShardID: 1, NamespaceID: "b", WorkflowID: "a", RunID: "a"}, {ShardID: 1, NamespaceID: "a", WorkflowID: "b", RunID: "a"}, {ShardID: 1, NamespaceID: "a", WorkflowID: "a", RunID: "a"}, {ShardID: 2, NamespaceID: "a", WorkflowID: "a", RunID: "a"}} {
		_, err := s.executions.InsertOne(ctx, executionDocument{ID: id, Info: toStoredBlob(persistence.NewDataBlob([]byte(id.NamespaceID+id.WorkflowID+id.RunID), "Proto3")), State: toStoredBlob(blob)})
		require.NoError(t, err)
	}
	req := &persistence.ListConcreteExecutionsRequest{ShardID: 1, PageSize: 2}
	page, err := s.ListConcreteExecutions(ctx, req)
	require.NoError(t, err)
	require.Len(t, page.States, 2)
	require.Equal(t, "aaa", string(page.States[0].ExecutionInfo.Data))
	require.Equal(t, "aba", string(page.States[1].ExecutionInfo.Data))
	require.NotEmpty(t, page.NextPageToken)
	req.PageToken = page.NextPageToken
	page, err = s.ListConcreteExecutions(ctx, req)
	require.NoError(t, err)
	require.Len(t, page.States, 1)
	require.Equal(t, "baa", string(page.States[0].ExecutionInfo.Data))
	require.Empty(t, page.NextPageToken)
	req.ShardID = 2
	_, err = s.ListConcreteExecutions(ctx, req)
	require.Error(t, err)
	for _, id := range []int64{4, 1, 3, 2} {
		require.NoError(t, s.PutReplicationTaskToDLQ(ctx, &persistence.PutReplicationTaskToDLQRequest{ShardID: 1, SourceClusterName: "cluster", TaskInfo: &persistencespb.ReplicationTaskInfo{TaskId: id}}))
	}
	require.NoError(t, s.PutReplicationTaskToDLQ(ctx, &persistence.PutReplicationTaskToDLQRequest{ShardID: 1, SourceClusterName: "cluster", TaskInfo: &persistencespb.ReplicationTaskInfo{TaskId: 1}}))
	require.NoError(t, s.PutReplicationTaskToDLQ(ctx, &persistence.PutReplicationTaskToDLQRequest{ShardID: 1, SourceClusterName: "other", TaskInfo: &persistencespb.ReplicationTaskInfo{TaskId: 1}}))
	get := &persistence.GetReplicationTasksFromDLQRequest{SourceClusterName: "cluster", GetHistoryTasksRequest: persistence.GetHistoryTasksRequest{ShardID: 1, BatchSize: 2, InclusiveMinTaskKey: tasks.NewImmediateKey(1), ExclusiveMaxTaskKey: tasks.NewImmediateKey(4)}}
	first, err := s.GetReplicationTasksFromDLQ(ctx, get)
	require.NoError(t, err)
	require.Len(t, first.Tasks, 2)
	require.EqualValues(t, 1, first.Tasks[0].Key.TaskID)
	require.EqualValues(t, 2, first.Tasks[1].Key.TaskID)
	get.NextPageToken = first.NextPageToken
	second, err := s.GetReplicationTasksFromDLQ(ctx, get)
	require.NoError(t, err)
	require.Len(t, second.Tasks, 1)
	require.EqualValues(t, 3, second.Tasks[0].Key.TaskID)
	require.NoError(t, s.DeleteReplicationTaskFromDLQ(ctx, &persistence.DeleteReplicationTaskFromDLQRequest{SourceClusterName: "cluster", CompleteHistoryTaskRequest: persistence.CompleteHistoryTaskRequest{ShardID: 1, TaskKey: tasks.NewImmediateKey(1)}}))
	require.NoError(t, s.RangeDeleteReplicationTaskFromDLQ(ctx, &persistence.RangeDeleteReplicationTaskFromDLQRequest{SourceClusterName: "cluster", RangeCompleteHistoryTasksRequest: persistence.RangeCompleteHistoryTasksRequest{ShardID: 1, InclusiveMinTaskKey: tasks.NewImmediateKey(2), ExclusiveMaxTaskKey: tasks.NewImmediateKey(4)}}))
	empty, err := s.IsReplicationDLQEmpty(ctx, get)
	require.NoError(t, err)
	require.False(t, empty)
	count, err := s.replicationDLQ.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.EqualValues(t, 2, count)
	require.NoError(t, s.DeleteReplicationTaskFromDLQ(ctx, &persistence.DeleteReplicationTaskFromDLQRequest{SourceClusterName: "cluster", CompleteHistoryTaskRequest: persistence.CompleteHistoryTaskRequest{ShardID: 1, TaskKey: tasks.NewImmediateKey(4)}}))
	empty, err = s.IsReplicationDLQEmpty(ctx, get)
	require.NoError(t, err)
	require.True(t, empty)
}
