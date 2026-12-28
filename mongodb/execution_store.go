package mongodb

import (
	"go.temporal.io/server/common/persistence"
)

type executionStore struct {
	*executionRecords
	*historyRecords
	*historyTaskRecords
}

var _ persistence.ExecutionStore = (*executionStore)(nil)

func (*executionStore) Close()          {}
func (*executionStore) GetName() string { return "mongodb" }
func (s *executionStore) GetHistoryBranchUtil() persistence.HistoryBranchUtil {
	return s.branchUtil
}
