//go:build server_integration

package integration

import (
	"context"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	operatorservice "go.temporal.io/api/operatorservice/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	workflowservice "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	adminservice "go.temporal.io/server/api/adminservice/v1"
	servercommonpb "go.temporal.io/server/api/common/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestServerZFailureGeneratedDLQs(t *testing.T) {
	addressA, addressB := os.Getenv("TEMPORAL_TEST_CLUSTER_A"), os.Getenv("TEMPORAL_TEST_CLUSTER_B")
	namespaceName, workflowID, marker := os.Getenv("TEMPORAL_TEST_DLQ_NAMESPACE"), os.Getenv("TEMPORAL_TEST_DLQ_WORKFLOW"), os.Getenv("TEMPORAL_TEST_DLQ_MARKER")
	if addressA == "" || addressB == "" || namespaceName == "" || workflowID == "" || marker == "" {
		t.Skip("isolated DLQ fault environment is not configured")
	}
	require.True(t, strings.Contains(marker, "temporal-replication-test."))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	a, err := client.Dial(client.Options{HostPort: addressA})
	require.NoError(t, err)
	defer a.Close()
	b, err := client.Dial(client.Options{HostPort: addressB})
	require.NoError(t, err)
	defer b.Close()
	for _, pair := range []struct {
		c      client.Client
		remote string
	}{{a, addressB}, {b, addressA}} {
		_, err := pair.c.OperatorService().AddOrUpdateRemoteCluster(ctx, &operatorservice.AddOrUpdateRemoteClusterRequest{FrontendAddress: pair.remote, EnableRemoteClusterConnection: true, EnableReplication: true})
		require.NoError(t, err)
	}
	conn, err := grpc.NewClient(addressB, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close()) }()
	admin := adminservice.NewAdminServiceClient(conn)
	require.NoError(t, os.WriteFile(marker, []byte("fail"), 0o600))
	defer func() { _ = os.Remove(marker) }()
	registration := &workflowservice.RegisterNamespaceRequest{Namespace: namespaceName, IsGlobalNamespace: true, ActiveClusterName: "cluster-a", Clusters: []*replicationpb.ClusterReplicationConfig{{ClusterName: "cluster-a"}, {ClusterName: "cluster-b"}}, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)}
	var registerErr error
	for deadline := time.Now().Add(90 * time.Second); time.Now().Before(deadline); {
		_, registerErr = a.WorkflowService().RegisterNamespace(ctx, registration)
		if registerErr == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Second):
		}
	}
	require.NoError(t, registerErr)
	const endID int64 = math.MaxInt64 - 1
	var namespaceTaskID int64
	require.Eventually(t, func() bool {
		response, err := admin.GetDLQMessages(ctx, &adminservice.GetDLQMessagesRequest{Type: enumsspb.DEAD_LETTER_QUEUE_TYPE_NAMESPACE, InclusiveEndMessageId: endID, MaximumPageSize: 100})
		if err != nil {
			return false
		}
		for _, task := range response.GetReplicationTasks() {
			if task.GetNamespaceTaskAttributes().GetInfo().GetName() == namespaceName {
				namespaceTaskID = task.GetSourceTaskId()
				return true
			}
		}
		return false
	}, 90*time.Second, time.Second, "failed namespace task did not reach DLQ")
	require.NoError(t, os.Remove(marker))
	_, err = admin.MergeDLQMessages(ctx, &adminservice.MergeDLQMessagesRequest{Type: enumsspb.DEAD_LETTER_QUEUE_TYPE_NAMESPACE, InclusiveEndMessageId: namespaceTaskID, MaximumPageSize: 100})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		response, err := b.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: namespaceName})
		return err == nil && response.GetIsGlobalNamespace()
	}, 90*time.Second, time.Second, "merged namespace task did not recover")
	active, err := client.Dial(client.Options{HostPort: addressA, Namespace: namespaceName})
	require.NoError(t, err)
	defer active.Close()
	tq := "dlq-task-queue"
	w := worker.New(active, tq, worker.Options{})
	w.RegisterWorkflow(replicationWorkflow)
	require.NoError(t, w.Start())
	defer w.Stop()
	require.NoError(t, os.WriteFile(marker, []byte("fail"), 0o600))
	var run client.WorkflowRun
	var startErr error
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); {
		run, startErr = active.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: workflowID, TaskQueue: tq}, replicationWorkflow)
		if startErr == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Second):
		}
	}
	require.NoError(t, startErr)
	var result string
	require.NoError(t, run.Get(ctx, &result))
	require.Equal(t, "replicated", result)
	description, err := a.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: namespaceName})
	require.NoError(t, err)
	shard := common.WorkflowIDToHistoryShard(description.GetNamespaceInfo().GetId(), workflowID, 4)
	if os.Getenv("TEMPORAL_TEST_DLQ_MODE") == "v2" {
		verifyFailureGeneratedV2DLQ(t, ctx, admin, b, namespaceName, workflowID, marker)
		return
	}
	require.Eventually(t, func() bool {
		response, err := admin.GetDLQMessages(ctx, &adminservice.GetDLQMessagesRequest{Type: enumsspb.DEAD_LETTER_QUEUE_TYPE_REPLICATION, ShardId: shard, SourceCluster: "cluster-a", InclusiveEndMessageId: endID, MaximumPageSize: 100})
		if err != nil {
			return false
		}
		for _, info := range response.GetReplicationTasksInfo() {
			if info.GetWorkflowId() == workflowID {
				return true
			}
		}
		return false
	}, 120*time.Second, time.Second, "failed history replication task did not reach DLQ")
	require.NoError(t, os.Remove(marker))
	var recovered bool
	var lastErr error
	for deadline := time.Now().Add(90 * time.Second); time.Now().Before(deadline); {
		pending, readErr := admin.GetDLQMessages(ctx, &adminservice.GetDLQMessagesRequest{Type: enumsspb.DEAD_LETTER_QUEUE_TYPE_REPLICATION, ShardId: shard, SourceCluster: "cluster-a", InclusiveEndMessageId: endID, MaximumPageSize: 100})
		lastErr = readErr
		if readErr == nil && len(pending.GetReplicationTasksInfo()) > 0 {
			lastID := pending.GetReplicationTasksInfo()[len(pending.GetReplicationTasksInfo())-1].GetTaskId()
			_, lastErr = admin.MergeDLQMessages(ctx, &adminservice.MergeDLQMessagesRequest{Type: enumsspb.DEAD_LETTER_QUEUE_TYPE_REPLICATION, ShardId: shard, SourceCluster: "cluster-a", InclusiveEndMessageId: lastID, MaximumPageSize: 100})
		}
		if lastErr == nil {
			response, err := b.WorkflowService().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{Namespace: namespaceName, Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID}})
			lastErr = err
			if err == nil {
				for _, event := range response.GetHistory().GetEvents() {
					if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED {
						recovered = true
						break
					}
				}
			}
		}
		if recovered {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Second):
		}
	}
	require.Truef(t, recovered, "merged history task did not recover workflow: %v", lastErr)
}

func verifyFailureGeneratedV2DLQ(t *testing.T, ctx context.Context, admin adminservice.AdminServiceClient, standby client.Client, namespaceName, workflowID, marker string) {
	t.Helper()
	key := &servercommonpb.HistoryDLQKey{TaskCategory: int32(tasks.CategoryReplication.ID()), SourceCluster: "cluster-a", TargetCluster: "cluster-b"}
	require.Eventually(t, func() bool {
		response, err := admin.GetDLQTasks(ctx, &adminservice.GetDLQTasksRequest{DlqKey: key, PageSize: 100})
		return err == nil && len(response.GetDlqTasks()) > 0
	}, 120*time.Second, time.Second, "failed history replication task did not reach DLQ V2")
	require.NoError(t, os.Remove(marker))
	var recovered bool
	var lastErr error
	var jobToken []byte
	for deadline := time.Now().Add(120 * time.Second); time.Now().Before(deadline); {
		if len(jobToken) == 0 {
			pending, err := admin.GetDLQTasks(ctx, &adminservice.GetDLQTasksRequest{DlqKey: key, PageSize: 100})
			lastErr = err
			if err == nil && len(pending.GetDlqTasks()) > 0 {
				last := pending.GetDlqTasks()[len(pending.GetDlqTasks())-1].GetMetadata()
				job, err := admin.MergeDLQTasks(ctx, &adminservice.MergeDLQTasksRequest{DlqKey: key, InclusiveMaxTaskMetadata: last, BatchSize: 100})
				lastErr = err
				if err == nil {
					jobToken = job.GetJobToken()
				}
			}
		} else {
			job, err := admin.DescribeDLQJob(ctx, &adminservice.DescribeDLQJobRequest{JobToken: jobToken})
			lastErr = err
			if err == nil && job.GetOperationState() == enumsspb.DLQ_OPERATION_STATE_FAILED {
				t.Fatal("DLQ V2 merge job failed")
			}
			if err == nil && job.GetOperationState() == enumsspb.DLQ_OPERATION_STATE_COMPLETED {
				jobToken = nil
			}
		}
		response, err := standby.WorkflowService().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{Namespace: namespaceName, Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID}})
		if err == nil {
			for _, event := range response.GetHistory().GetEvents() {
				if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED {
					recovered = true
					break
				}
			}
		}
		if recovered && len(jobToken) == 0 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Second):
		}
	}
	require.Truef(t, recovered, "DLQ V2 merge did not recover workflow: %v", lastErr)
	require.Eventually(t, func() bool {
		response, err := admin.GetDLQTasks(ctx, &adminservice.GetDLQTasksRequest{DlqKey: key, PageSize: 100})
		return err == nil && len(response.GetDlqTasks()) == 0
	}, 30*time.Second, time.Second, "DLQ V2 was not drained")
}
