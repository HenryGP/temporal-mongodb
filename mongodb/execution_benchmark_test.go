//go:build integration

package mongodb

import (
	"context"
	"fmt"
	"os"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
)

// BenchmarkExecutionMutation measures a single writer, not a representative server workload.
func BenchmarkExecutionMutation(b *testing.B) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		b.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := context.Background()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = client.Disconnect(ctx) }()
	db := client.Database("temporal_bench_" + bson.NewObjectID().Hex())
	defer func() { _ = db.Drop(ctx) }()
	if err := InitializeSchema(ctx, db); err != nil {
		b.Fatal(err)
	}
	shards := db.Collection("shards")
	if _, err := shards.InsertOne(ctx, shardDocument{ID: 1, RangeID: 10}); err != nil {
		b.Fatal(err)
	}
	records := &executionRecords{current: db.Collection("current_executions"), executions: db.Collection("workflow_executions"), components: db.Collection("execution_components"), historyTasks: &historyTaskRecords{shards: shards, tasks: db.Collection("history_tasks")}}
	state := &persistencespb.WorkflowExecutionState{RunId: "run", State: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING}
	blob, err := serialization.NewSerializer().WorkflowExecutionStateToBlob(state)
	if err != nil {
		b.Fatal(err)
	}
	info := persistence.NewDataBlob([]byte("info"), "Proto3")
	if _, err := records.CreateWorkflowExecution(ctx, &persistence.InternalCreateWorkflowExecutionRequest{ShardID: 1, RangeID: 10, NewWorkflowSnapshot: persistence.InternalWorkflowSnapshot{NamespaceID: "ns", WorkflowID: "wf", RunID: "run", ExecutionState: state, ExecutionStateBlob: blob, ExecutionInfoBlob: info, NextEventID: 3}}); err != nil {
		b.Fatal(err)
	}
	req := &persistence.InternalUpdateWorkflowExecutionRequest{ShardID: 1, RangeID: 10, Mode: persistence.UpdateWorkflowModeUpdateCurrent, UpdateWorkflowMutation: persistence.InternalWorkflowMutation{NamespaceID: "ns", WorkflowID: "wf", RunID: "run", ExecutionState: state, ExecutionStateBlob: blob, ExecutionInfoBlob: info}}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req.UpdateWorkflowMutation.Condition = int64(i + 3)
		req.UpdateWorkflowMutation.NextEventID = int64(i + 4)
		if err := records.UpdateWorkflowExecution(ctx, req); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkConcurrentExecutionMutation compares four small, independent executions
// sharing one shard with four executions on separate shards. It is not a server workload.
func BenchmarkConcurrentExecutionMutation(b *testing.B) {
	for _, sameShard := range []bool{true, false} {
		name := "separate_shards"
		if sameShard {
			name = "shared_shard"
		}
		b.Run(name, func(b *testing.B) {
			uri := os.Getenv("MONGODB_TEST_URI")
			if uri == "" {
				b.Skip("MONGODB_TEST_URI is not set")
			}
			ctx := context.Background()
			client, err := mongo.Connect(options.Client().ApplyURI(uri))
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = client.Disconnect(ctx) }()
			db := client.Database("temporal_concurrent_bench_" + bson.NewObjectID().Hex())
			defer func() { _ = db.Drop(ctx) }()
			if err := InitializeSchema(ctx, db); err != nil {
				b.Fatal(err)
			}
			shards := db.Collection("shards")
			records := &executionRecords{current: db.Collection("current_executions"), executions: db.Collection("workflow_executions"), components: db.Collection("execution_components"), historyTasks: &historyTaskRecords{shards: shards, tasks: db.Collection("history_tasks")}}
			state := &persistencespb.WorkflowExecutionState{RunId: "run", State: enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING}
			blob, err := serialization.NewSerializer().WorkflowExecutionStateToBlob(state)
			if err != nil {
				b.Fatal(err)
			}
			info := persistence.NewDataBlob([]byte("info"), "Proto3")
			requests := make([]*persistence.InternalUpdateWorkflowExecutionRequest, 4)
			for i := range requests {
				shard := int32(i + 1)
				if sameShard {
					shard = 1
				}
				if !sameShard || i == 0 {
					if _, err := shards.InsertOne(ctx, shardDocument{ID: shard, RangeID: 10}); err != nil {
						b.Fatal(err)
					}
				}
				workflow := fmt.Sprintf("workflow-%d", i)
				if _, err := records.CreateWorkflowExecution(ctx, &persistence.InternalCreateWorkflowExecutionRequest{ShardID: shard, RangeID: 10, NewWorkflowSnapshot: persistence.InternalWorkflowSnapshot{NamespaceID: "ns", WorkflowID: workflow, RunID: "run", ExecutionState: state, ExecutionStateBlob: blob, ExecutionInfoBlob: info, NextEventID: 3}}); err != nil {
					b.Fatal(err)
				}
				requests[i] = &persistence.InternalUpdateWorkflowExecutionRequest{ShardID: shard, RangeID: 10, Mode: persistence.UpdateWorkflowModeUpdateCurrent, UpdateWorkflowMutation: persistence.InternalWorkflowMutation{NamespaceID: "ns", WorkflowID: workflow, RunID: "run", ExecutionState: state, ExecutionStateBlob: blob, ExecutionInfoBlob: info}}
			}
			b.ResetTimer()
			results := make(chan error, len(requests))
			for i, req := range requests {
				go func() {
					count := b.N / len(requests)
					if i < b.N%len(requests) {
						count++
					}
					for n := 0; n < count; n++ {
						req.UpdateWorkflowMutation.Condition = int64(n + 3)
						req.UpdateWorkflowMutation.NextEventID = int64(n + 4)
						if err := records.UpdateWorkflowExecution(ctx, req); err != nil {
							results <- err
							return
						}
					}
					results <- nil
				}()
			}
			for range requests {
				if err := <-results; err != nil {
					b.Error(err)
				}
			}
			b.StopTimer()
		})
	}
}
