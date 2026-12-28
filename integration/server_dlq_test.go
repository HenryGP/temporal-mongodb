//go:build server_integration

package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	namespacepb "go.temporal.io/api/namespace/v1"
	adminservice "go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/HenryGP/temporal-mongodb/mongodb"
)

// verifyServerDLQs injects known tasks into the isolated standby database, then
// reads and purges them through Temporal's admin APIs. It does not simulate the
// original replication failures that normally produce these tasks.
func verifyServerDLQs(t *testing.T, ctx context.Context, address, database, namespaceID, namespaceName, workflowID, runID string, firstEventID, nextEventID, version int64) {
	t.Helper()
	require.True(t, strings.HasPrefix(database, "temporal_xdc_b_"), "DLQ injection requires the temporary standby database")
	factory := (&mongodb.Factory{}).NewFactory(config.CustomDatastoreConfig{Name: "mongodb", IndexName: "test", Options: map[string]any{"uri": "mongodb://localhost:27017/?replicaSet=rs0&directConnection=true", "database": database}}, nil, "cluster-b", nil, nil, nil)
	defer factory.Close()
	queue, err := factory.NewQueue(persistence.NamespaceReplicationQueueType)
	require.NoError(t, err)
	payload, err := serialization.NewSerializer().ReplicationTaskToBlob(&replicationspb.ReplicationTask{TaskType: enumsspb.REPLICATION_TASK_TYPE_NAMESPACE_TASK, Attributes: &replicationspb.ReplicationTask_NamespaceTaskAttributes{NamespaceTaskAttributes: &replicationspb.NamespaceTaskAttributes{Id: namespaceID, Info: &namespacepb.NamespaceInfo{Name: namespaceName}}}})
	require.NoError(t, err)
	_, err = queue.EnqueueMessageToDLQ(ctx, payload)
	require.NoError(t, err)
	last, err := queue.EnqueueMessageToDLQ(ctx, payload)
	require.NoError(t, err)
	require.Positive(t, last)
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close()) }()
	admin := adminservice.NewAdminServiceClient(conn)
	namespaceRead, err := admin.GetDLQMessages(ctx, &adminservice.GetDLQMessagesRequest{Type: enumsspb.DEAD_LETTER_QUEUE_TYPE_NAMESPACE, InclusiveEndMessageId: last, MaximumPageSize: 10})
	require.NoError(t, err)
	require.Len(t, namespaceRead.ReplicationTasks, 2)
	require.Equal(t, namespaceName, namespaceRead.ReplicationTasks[0].GetNamespaceTaskAttributes().GetInfo().GetName())
	_, err = admin.PurgeDLQMessages(ctx, &adminservice.PurgeDLQMessagesRequest{Type: enumsspb.DEAD_LETTER_QUEUE_TYPE_NAMESPACE, InclusiveEndMessageId: last})
	require.NoError(t, err)
	namespaceRead, err = admin.GetDLQMessages(ctx, &adminservice.GetDLQMessagesRequest{Type: enumsspb.DEAD_LETTER_QUEUE_TYPE_NAMESPACE, InclusiveEndMessageId: last + 1, MaximumPageSize: 10})
	require.NoError(t, err)
	require.Empty(t, namespaceRead.ReplicationTasks)
	execution, err := factory.NewExecutionStore()
	require.NoError(t, err)
	shard := common.WorkflowIDToHistoryShard(namespaceID, workflowID, 4)
	const taskID int64 = 123456789
	require.NoError(t, execution.PutReplicationTaskToDLQ(ctx, &persistence.PutReplicationTaskToDLQRequest{ShardID: shard, SourceClusterName: "cluster-a", TaskInfo: &persistencespb.ReplicationTaskInfo{NamespaceId: namespaceID, WorkflowId: workflowID, RunId: runID, TaskType: enumsspb.TASK_TYPE_REPLICATION_HISTORY, TaskId: taskID, FirstEventId: firstEventID, NextEventId: nextEventID, Version: version}}))
	historyRead, err := admin.GetDLQMessages(ctx, &adminservice.GetDLQMessagesRequest{Type: enumsspb.DEAD_LETTER_QUEUE_TYPE_REPLICATION, ShardId: shard, SourceCluster: "cluster-a", InclusiveEndMessageId: taskID, MaximumPageSize: 10})
	require.NoError(t, err)
	require.Len(t, historyRead.ReplicationTasksInfo, 1)
	require.Equal(t, workflowID, historyRead.ReplicationTasksInfo[0].GetWorkflowId())
	_, err = admin.PurgeDLQMessages(ctx, &adminservice.PurgeDLQMessagesRequest{Type: enumsspb.DEAD_LETTER_QUEUE_TYPE_REPLICATION, ShardId: shard, SourceCluster: "cluster-a", InclusiveEndMessageId: taskID})
	require.NoError(t, err)
	empty, err := execution.IsReplicationDLQEmpty(ctx, &persistence.GetReplicationTasksFromDLQRequest{SourceClusterName: "cluster-a", GetHistoryTasksRequest: persistence.GetHistoryTasksRequest{ShardID: shard, InclusiveMinTaskKey: tasks.NewImmediateKey(0)}})
	require.NoError(t, err)
	require.True(t, empty)
}
