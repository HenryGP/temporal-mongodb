//go:build server_integration

package integration

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	operatorservice "go.temporal.io/api/operatorservice/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	workflowservice "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/durationpb"
)

func replicationWorkflow(workflow.Context) (string, error) { return "replicated", nil }

func replicationWaitingWorkflow(ctx workflow.Context) (string, error) {
	if err := workflow.SetQueryHandler(ctx, "ready", func() (bool, error) { return true, nil }); err != nil {
		return "", err
	}
	var message string
	workflow.GetSignalChannel(ctx, "resume").Receive(ctx, &message)
	return message, nil
}

func TestServerReplication(t *testing.T) {
	addressA, addressB := os.Getenv("TEMPORAL_TEST_CLUSTER_A"), os.Getenv("TEMPORAL_TEST_CLUSTER_B")
	if addressA == "" || addressB == "" {
		t.Skip("two-cluster test environment is not configured")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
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
	namespace := "mongodb-replication-" + uuid.NewString()
	registration := &workflowservice.RegisterNamespaceRequest{Namespace: namespace, IsGlobalNamespace: true, ActiveClusterName: "cluster-a", Clusters: []*replicationpb.ClusterReplicationConfig{{ClusterName: "cluster-a"}, {ClusterName: "cluster-b"}}, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)}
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
	require.Eventually(t, func() bool {
		result, err := b.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: namespace})
		return err == nil && result.GetIsGlobalNamespace()
	}, 90*time.Second, time.Second, "global namespace did not replicate")
	active, err := client.Dial(client.Options{HostPort: addressA, Namespace: namespace})
	require.NoError(t, err)
	defer active.Close()
	taskQueue := "replication-" + uuid.NewString()
	w := worker.New(active, taskQueue, worker.Options{})
	w.RegisterWorkflow(replicationWorkflow)
	w.RegisterWorkflow(replicationWaitingWorkflow)
	require.NoError(t, w.Start())
	defer w.Stop()
	workflowID := "workflow-" + uuid.NewString()
	var run client.WorkflowRun
	var startErr error
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); {
		run, startErr = active.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: workflowID, TaskQueue: taskQueue}, replicationWorkflow)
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
	sourceHistory, err := a.WorkflowService().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{Namespace: namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: run.GetRunID()}})
	require.NoError(t, err)
	events := sourceHistory.GetHistory().GetEvents()
	require.NotEmpty(t, events)
	namespaceInfo, err := a.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: namespace})
	require.NoError(t, err)
	verifyServerDLQs(t, ctx, addressB, os.Getenv("TEMPORAL_TEST_MONGO_DB_B"), namespaceInfo.GetNamespaceInfo().GetId(), namespace, workflowID, run.GetRunID(), events[0].GetEventId(), events[len(events)-1].GetEventId()+1, events[0].GetVersion())
	var lastErr error
	replicated := false
	for deadline := time.Now().Add(90 * time.Second); time.Now().Before(deadline); {
		response, err := b.WorkflowService().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{Namespace: namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID}})
		lastErr = err
		if err == nil {
			for _, event := range response.GetHistory().GetEvents() {
				if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED {
					replicated = true
					break
				}
			}
		}
		if replicated {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Second):
		}
	}
	require.Truef(t, replicated, "workflow history did not replicate; last error: %v", lastErr)

	waitingID := "waiting-" + uuid.NewString()
	_, err = active.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: waitingID, TaskQueue: taskQueue}, replicationWaitingWorkflow)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		q, err := active.QueryWorkflow(ctx, waitingID, "", "ready")
		if err != nil {
			return false
		}
		var ready bool
		return q.Get(&ready) == nil && ready
	}, 30*time.Second, time.Second, "workflow did not reach its waiting state")
	require.Eventually(t, func() bool {
		response, err := b.WorkflowService().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{Namespace: namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: waitingID}})
		if err != nil {
			return false
		}
		for _, event := range response.GetHistory().GetEvents() {
			if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
				return true
			}
		}
		return false
	}, 90*time.Second, time.Second, "waiting workflow history did not replicate")
	failover, err := a.WorkflowService().UpdateNamespace(ctx, &workflowservice.UpdateNamespaceRequest{Namespace: namespace, ReplicationConfig: &replicationpb.NamespaceReplicationConfig{ActiveClusterName: "cluster-b"}})
	require.NoError(t, err)
	require.EqualValues(t, 2, failover.GetFailoverVersion())
	require.Eventually(t, func() bool {
		response, err := b.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: namespace})
		return err == nil && response.GetReplicationConfig().GetActiveClusterName() == "cluster-b"
	}, 90*time.Second, time.Second, "namespace failover did not replicate")
	standby, err := client.Dial(client.Options{HostPort: addressB, Namespace: namespace})
	require.NoError(t, err)
	defer standby.Close()
	standbyWorker := worker.New(standby, taskQueue, worker.Options{})
	standbyWorker.RegisterWorkflow(replicationWaitingWorkflow)
	require.NoError(t, standbyWorker.Start())
	defer standbyWorker.Stop()
	var signalErr error
	for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); {
		signalErr = standby.SignalWorkflow(ctx, waitingID, "", "resume", "failed over")
		if signalErr == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Second):
		}
	}
	require.NoError(t, signalErr)
	var resumed string
	require.NoError(t, standby.GetWorkflow(ctx, waitingID, "").Get(ctx, &resumed))
	require.Equal(t, "failed over", resumed)
	require.Eventually(t, func() bool {
		response, err := a.WorkflowService().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{Namespace: namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: waitingID}})
		if err != nil {
			return false
		}
		for _, event := range response.GetHistory().GetEvents() {
			if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED {
				return true
			}
		}
		return false
	}, 90*time.Second, time.Second, "completion after failover did not replicate back to the first cluster")
}
