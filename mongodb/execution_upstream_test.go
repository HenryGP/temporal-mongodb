//go:build integration

package mongodb

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	persistencetests "go.temporal.io/server/common/persistence/tests"
)

type creationTestStore struct {
	*historyTestStore
	records *executionRecords
}

func (s *creationTestStore) CreateWorkflowExecution(ctx context.Context, req *persistence.InternalCreateWorkflowExecutionRequest) (*persistence.InternalCreateWorkflowExecutionResponse, error) {
	return s.records.CreateWorkflowExecution(ctx, req)
}

func (s *creationTestStore) UpdateWorkflowExecution(ctx context.Context, req *persistence.InternalUpdateWorkflowExecutionRequest) error {
	return s.records.UpdateWorkflowExecution(ctx, req)
}

func (s *creationTestStore) SetWorkflowExecution(ctx context.Context, req *persistence.InternalSetWorkflowExecutionRequest) error {
	return s.records.SetWorkflowExecution(ctx, req)
}

func (s *creationTestStore) ConflictResolveWorkflowExecution(ctx context.Context, req *persistence.InternalConflictResolveWorkflowExecutionRequest) error {
	return s.records.ConflictResolveWorkflowExecution(ctx, req)
}

func (s *creationTestStore) GetWorkflowExecution(ctx context.Context, req *persistence.GetWorkflowExecutionRequest) (*persistence.InternalGetWorkflowExecutionResponse, error) {
	return s.records.GetWorkflowExecution(ctx, req)
}

func (s *creationTestStore) GetCurrentExecution(ctx context.Context, req *persistence.GetCurrentExecutionRequest) (*persistence.InternalGetCurrentExecutionResponse, error) {
	return s.records.GetCurrentExecution(ctx, req)
}

func (s *creationTestStore) DeleteWorkflowExecution(ctx context.Context, req *persistence.DeleteWorkflowExecutionRequest) error {
	return s.records.DeleteWorkflowExecution(ctx, req)
}

func (s *creationTestStore) DeleteCurrentWorkflowExecution(ctx context.Context, req *persistence.DeleteCurrentWorkflowExecutionRequest) error {
	return s.records.DeleteCurrentWorkflowExecution(ctx, req)
}

func TestUpstreamWorkflowCreation(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_creation_upstream_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	require.NoError(t, InitializeSchema(ctx, db))
	serializer := serialization.NewSerializer()
	history := &historyRecords{nodes: db.Collection("history_nodes"), branches: db.Collection("history_branches"), branchUtil: persistence.NewHistoryBranchUtil(serializer)}
	records := &executionRecords{current: db.Collection("current_executions"), executions: db.Collection("workflow_executions"), components: db.Collection("execution_components"), history: history, historyTasks: &historyTaskRecords{shards: db.Collection("shards"), tasks: db.Collection("history_tasks")}}
	store := &creationTestStore{historyTestStore: &historyTestStore{history: history}, records: records}
	base := persistencetests.NewExecutionMutableStateSuite(t, &shardStore{collection: db.Collection("shards")}, store, serializer, log.NewNoopLogger())
	for _, tc := range []struct {
		name string
		run  func()
	}{
		{"brand new", base.TestCreate_BrandNew},
		{"brand new CHASM", base.TestCreate_BrandNew_CHASM},
		{"current conflict", base.TestCreate_BrandNew_CurrentConflict},
		{"reuse", base.TestCreate_Reuse},
		{"reuse CHASM", base.TestCreate_Reuse_CHASM},
		{"reuse conflict", base.TestCreate_Reuse_CurrentConflict},
		{"zombie", base.TestCreate_Zombie},
		{"duplicate run conflict", base.TestCreate_Conflict},
		{"update current", base.TestUpdate_NotZombie},
		{"update current CHASM", base.TestUpdate_NotZombie_CHASM},
		{"update current conflict", base.TestUpdate_NotZombie_CurrentConflict},
		{"update condition conflict", base.TestUpdate_NotZombie_Conflict},
		{"update with new", base.TestUpdate_NotZombie_WithNew},
		{"update zombie", base.TestUpdate_Zombie},
		{"update zombie current conflict", base.TestUpdate_Zombie_CurrentConflict},
		{"update zombie condition conflict", base.TestUpdate_Zombie_Conflict},
		{"update zombie with new", base.TestUpdate_Zombie_WithNew},
		{"update closed current", base.TestUpdate_ClosedWorkflow_IsCurrent},
		{"update closed noncurrent", base.TestUpdate_ClosedWorkflow_IsNonCurrent},
		{"conflict suppress", base.TestConflictResolve_SuppressCurrent},
		{"conflict suppress current conflict", base.TestConflictResolve_SuppressCurrent_CurrentConflict},
		{"conflict suppress reset conflict", base.TestConflictResolve_SuppressCurrent_Conflict_Case1},
		{"conflict suppress mutation conflict", base.TestConflictResolve_SuppressCurrent_Conflict_Case2},
		{"conflict suppress new", base.TestConflictResolve_SuppressCurrent_WithNew},
		{"conflict suppress new CHASM", base.TestConflictResolve_SuppressCurrent_WithNew_CHASM},
		{"conflict reset current", base.TestConflictResolve_ResetCurrent},
		{"conflict reset current conflict", base.TestConflictResolve_ResetCurrent_CurrentConflict},
		{"conflict reset condition", base.TestConflictResolve_ResetCurrent_Conflict},
		{"conflict reset new", base.TestConflictResolve_ResetCurrent_WithNew},
		{"conflict zombie", base.TestConflictResolve_Zombie},
		{"conflict zombie current", base.TestConflictResolve_Zombie_CurrentConflict},
		{"conflict zombie condition", base.TestConflictResolve_Zombie_Conflict},
		{"conflict zombie new", base.TestConflictResolve_Zombie_WithNew},
		{"set missing", base.TestSet_NotExists},
		{"set conflict", base.TestSet_Conflict},
		{"set", base.TestSet},
		{"set CHASM", base.TestSet_CHASM},
		{"delete existing", base.TestDelete_Exists},
		{"delete missing", base.TestDelete_NotExists},
		{"delete current", base.TestDeleteCurrent_IsCurrent},
		{"delete non-current", base.TestDeleteCurrent_NotCurrent},
	} {
		t.Run(tc.name, func(t *testing.T) { base.SetT(t); base.SetupTest(); defer base.TearDownTest(); tc.run() })
	}
}
