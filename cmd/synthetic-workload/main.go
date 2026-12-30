package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

const (
	workflowName = "SyntheticSmokeWorkflow"
	activityName = "SyntheticSmokeActivity"
)

type activityInput struct {
	Target string
	Step   string
	Value  string
	Delay  time.Duration
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	flags := flag.NewFlagSet("synthetic-workload", flag.ContinueOnError)
	target := flags.String("target", "", "label shown in output (for example kind, local-server, or port-forward)")
	address := flags.String("address", envOr("TEMPORAL_ADDRESS", "localhost:7233"), "Temporal frontend host:port")
	namespace := flags.String("namespace", envOr("TEMPORAL_NAMESPACE", "default"), "Temporal namespace")
	taskQueue := flags.String("task-queue", "temporal-mongodb-synthetic-"+uuid.NewString(), "task queue for this worker and workflow")
	activityDelay := flags.Duration("activity-delay", 750*time.Millisecond, "delay in each activity so progress is visible")
	timeout := flags.Duration("timeout", 2*time.Minute, "overall workflow deadline")
	if err := flags.Parse(os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected positional arguments; see --help")
	}
	if strings.TrimSpace(*target) == "" {
		return errors.New("--target is required; choose a label such as kind, local-server, or port-forward")
	}
	if strings.TrimSpace(*address) == "" || strings.TrimSpace(*namespace) == "" || strings.TrimSpace(*taskQueue) == "" {
		return errors.New("--address, --namespace, and --task-queue must not be empty")
	}
	if *activityDelay < 0 {
		return errors.New("--activity-delay must not be negative")
	}
	if *timeout <= 0 {
		return errors.New("--timeout must be positive")
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	temporalClient, err := client.Dial(client.Options{HostPort: *address, Namespace: *namespace})
	if err != nil {
		return fmt.Errorf("connect to Temporal at %s (namespace %s): %w", *address, *namespace, err)
	}
	defer temporalClient.Close()

	w := worker.New(temporalClient, *taskQueue, worker.Options{})
	w.RegisterWorkflowWithOptions(syntheticWorkflow, workflow.RegisterOptions{Name: workflowName})
	w.RegisterActivityWithOptions(syntheticActivity, activity.RegisterOptions{Name: activityName})
	if err := w.Start(); err != nil {
		return fmt.Errorf("start synthetic worker: %w", err)
	}
	defer w.Stop()

	workflowID := fmt.Sprintf("synthetic-%s-%s", workflowIDPart(*target), uuid.NewString())
	fmt.Printf("target=%s address=%s namespace=%s task_queue=%s\n", *target, *address, *namespace, *taskQueue)
	fmt.Printf("workflow_started id=%s type=%s\n", workflowID, workflowName)

	run, err := temporalClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                       workflowID,
		TaskQueue:                *taskQueue,
		WorkflowExecutionTimeout: *timeout,
	}, workflowName, activityInput{Target: *target, Value: "start", Delay: *activityDelay})
	if err != nil {
		return fmt.Errorf("start workflow %s: %w", workflowID, err)
	}

	var result string
	if err := run.Get(ctx, &result); err != nil {
		return fmt.Errorf("workflow %s failed: %w", workflowID, err)
	}
	fmt.Printf("workflow_completed id=%s run_id=%s result=%q\n", workflowID, run.GetRunID(), result)
	fmt.Printf("inspect with: temporal workflow describe --namespace %s --workflow-id %s --address %s\n", *namespace, workflowID, *address)
	return nil
}

func syntheticWorkflow(ctx workflow.Context, input activityInput) (string, error) {
	activityCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		ScheduleToStartTimeout: 30 * time.Second,
		StartToCloseTimeout:    input.Delay + 20*time.Second,
		ScheduleToCloseTimeout: input.Delay + 30*time.Second,
		RetryPolicy:            &temporal.RetryPolicy{MaximumAttempts: 1},
	})

	value := input.Value
	for _, step := range []string{"prepare", "process", "verify"} {
		input.Step = step
		input.Value = value
		var next string
		if err := workflow.ExecuteActivity(activityCtx, activityName, input).Get(ctx, &next); err != nil {
			return "", fmt.Errorf("%s activity: %w", step, err)
		}
		value = next
	}
	return value, nil
}

func syntheticActivity(ctx context.Context, input activityInput) (string, error) {
	info := activity.GetInfo(ctx)
	fmt.Printf("activity_started target=%s workflow_id=%s step=%s input=%q\n", input.Target, info.WorkflowExecution.ID, input.Step, input.Value)
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-time.After(input.Delay):
	}
	result := fmt.Sprintf("%s(%s)", input.Step, input.Value)
	fmt.Printf("activity_completed target=%s workflow_id=%s step=%s result=%q\n", input.Target, info.WorkflowExecution.ID, input.Step, result)
	return result, nil
}

func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func workflowIDPart(target string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(target) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			b.WriteRune(r)
		} else if b.Len() > 0 && !strings.HasSuffix(b.String(), "-") {
			b.WriteByte('-')
		}
	}
	part := strings.Trim(b.String(), "-")
	if part == "" {
		return "target"
	}
	return part
}
