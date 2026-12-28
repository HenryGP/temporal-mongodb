//go:build server_integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	workflowservice "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/durationpb"
)

var smokeActivityAttempts atomic.Int32

func smokeActivity(context.Context) (string, error) {
	if smokeActivityAttempts.Add(1) == 1 {
		return "", fmt.Errorf("intentional retry")
	}
	return "activity complete", nil
}

func smokeWorkflow(ctx workflow.Context, generation int) (string, error) {
	if generation == 0 {
		activityContext := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second, RetryPolicy: &temporal.RetryPolicy{InitialInterval: 100 * time.Millisecond, BackoffCoefficient: 1, MaximumAttempts: 3}})
		var result string
		if err := workflow.ExecuteActivity(activityContext, smokeActivity).Get(ctx, &result); err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, 100*time.Millisecond); err != nil {
			return "", err
		}
		var signal string
		workflow.GetSignalChannel(ctx, "continue").Receive(ctx, &signal)
		return "", workflow.NewContinueAsNewError(ctx, smokeWorkflow, 1)
	}
	return "complete", nil
}

func smokeFailureWorkflow(workflow.Context) error {
	return temporal.NewNonRetryableApplicationError("intentional workflow failure", "smoke-failure", nil)
}

// This test creates a namespace and executes a workflow on the explicitly supplied server.
// It never starts a Temporal Server itself.
func TestServerWorkflowAndVisibility(t *testing.T) {
	address := os.Getenv("TEMPORAL_TEST_ADDRESS")
	if address == "" {
		t.Skip("TEMPORAL_TEST_ADDRESS is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	namespace := "mongodb-smoke-" + uuid.NewString()
	ns, err := client.NewNamespaceClient(client.Options{HostPort: address})
	require.NoError(t, err)
	defer ns.Close()
	require.NoError(t, ns.Register(ctx, &workflowservice.RegisterNamespaceRequest{Namespace: namespace, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)}))
	c, err := client.Dial(client.Options{HostPort: address, Namespace: namespace})
	require.NoError(t, err)
	defer c.Close()
	taskQueue := "smoke-" + uuid.NewString()
	w := worker.New(c, taskQueue, worker.Options{})
	w.RegisterWorkflow(smokeWorkflow)
	w.RegisterWorkflow(smokeFailureWorkflow)
	w.RegisterActivity(smokeActivity)
	smokeActivityAttempts.Store(0)
	require.NoError(t, w.Start())
	defer w.Stop()
	workflowID := "workflow-" + uuid.NewString()
	var run client.WorkflowRun
	var startErr error
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); {
		run, startErr = c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: workflowID, TaskQueue: taskQueue}, smokeWorkflow, 0)
		if startErr == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
	require.NoError(t, startErr)
	require.NoError(t, c.SignalWorkflow(ctx, workflowID, "", "continue", "go"))
	var result string
	require.NoError(t, run.Get(ctx, &result))
	require.Equal(t, "complete", result)
	require.GreaterOrEqual(t, smokeActivityAttempts.Load(), int32(2))
	described, err := c.DescribeWorkflowExecution(ctx, workflowID, "")
	require.NoError(t, err)
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, described.WorkflowExecutionInfo.Status)
	failedID := "failed-" + uuid.NewString()
	failed, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: failedID, TaskQueue: taskQueue}, smokeFailureWorkflow)
	require.NoError(t, err)
	require.Error(t, failed.Get(ctx, nil))
	failedDescription, err := c.DescribeWorkflowExecution(ctx, failedID, "")
	require.NoError(t, err)
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_FAILED, failedDescription.WorkflowExecutionInfo.Status)
	query := fmt.Sprintf("WorkflowId = '%s'", workflowID)
	require.Eventually(t, func() bool {
		response, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{Namespace: namespace, PageSize: 10, Query: query})
		return err == nil && len(response.Executions) > 0 && response.Executions[0].Status == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	}, 30*time.Second, 500*time.Millisecond, "completed workflow did not appear in visibility")
}

type recoveryIdentity struct {
	Namespace  string `json:"namespace"`
	TaskQueue  string `json:"task_queue"`
	WorkflowID string `json:"workflow_id"`
}

func recoveryWorkflow(ctx workflow.Context) (string, error) {
	if err := workflow.SetQueryHandler(ctx, "ready", func() (bool, error) { return true, nil }); err != nil {
		return "", err
	}
	var message string
	workflow.GetSignalChannel(ctx, "resume").Receive(ctx, &message)
	return message, nil
}

// The two recovery phases share an identity file and run on either side of a server restart.
func TestStartRecoveryWorkflow(t *testing.T) {
	address, path := os.Getenv("TEMPORAL_TEST_ADDRESS"), os.Getenv("TEMPORAL_RECOVERY_FILE")
	if address == "" || path == "" {
		t.Skip("recovery test environment is not configured")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	id := recoveryIdentity{Namespace: "mongodb-recovery-" + uuid.NewString(), TaskQueue: "recovery-" + uuid.NewString(), WorkflowID: "workflow-" + uuid.NewString()}
	ns, err := client.NewNamespaceClient(client.Options{HostPort: address})
	require.NoError(t, err)
	defer ns.Close()
	require.NoError(t, ns.Register(ctx, &workflowservice.RegisterNamespaceRequest{Namespace: id.Namespace, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)}))
	c, err := client.Dial(client.Options{HostPort: address, Namespace: id.Namespace})
	require.NoError(t, err)
	defer c.Close()
	w := worker.New(c, id.TaskQueue, worker.Options{})
	w.RegisterWorkflow(recoveryWorkflow)
	require.NoError(t, w.Start())
	defer w.Stop()
	var startErr error
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); {
		_, startErr = c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id.WorkflowID, TaskQueue: id.TaskQueue}, recoveryWorkflow)
		if startErr == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
	require.NoError(t, startErr)
	require.Eventually(t, func() bool {
		result, err := c.QueryWorkflow(ctx, id.WorkflowID, "", "ready")
		if err != nil {
			return false
		}
		var ready bool
		return result.Get(&ready) == nil && ready
	}, 30*time.Second, 500*time.Millisecond, "workflow did not reach its waiting state")
	data, err := json.Marshal(id)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, data, 0o600))
}

func TestCompleteRecoveryWorkflow(t *testing.T) {
	address, path := os.Getenv("TEMPORAL_TEST_ADDRESS"), os.Getenv("TEMPORAL_RECOVERY_FILE")
	if address == "" || path == "" {
		t.Skip("recovery test environment is not configured")
	}
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	var id recoveryIdentity
	require.NoError(t, json.Unmarshal(data, &id))
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	c, err := client.Dial(client.Options{HostPort: address, Namespace: id.Namespace})
	require.NoError(t, err)
	defer c.Close()
	w := worker.New(c, id.TaskQueue, worker.Options{})
	w.RegisterWorkflow(recoveryWorkflow)
	require.NoError(t, w.Start())
	defer w.Stop()
	require.NoError(t, c.SignalWorkflow(ctx, id.WorkflowID, "", "resume", "recovered"))
	var result string
	require.NoError(t, c.GetWorkflow(ctx, id.WorkflowID, "").Get(ctx, &result))
	require.Equal(t, "recovered", result)
}
