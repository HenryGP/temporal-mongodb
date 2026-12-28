package mongodb

import (
	"context"
	"strconv"

	"go.mongodb.org/mongo-driver/v2/mongo"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
)

//nolint:unused // Used by the snapshot insertion helper while the execution store is incomplete.
func toStoredBlob(blob *commonpb.DataBlob) *storedBlob {
	if blob == nil {
		return nil
	}
	return &storedBlob{Data: blob.GetData(), Encoding: blob.GetEncodingType().String()}
}

//nolint:unused // The execution store is not yet exposed by the factory.
func (s *executionRecords) insertWorkflowSnapshot(ctx context.Context, shardID int32, snapshot *persistence.InternalWorkflowSnapshot) error {
	if snapshot == nil || snapshot.ExecutionInfoBlob == nil || snapshot.ExecutionStateBlob == nil {
		return serviceerror.NewInvalidArgument("workflow execution info and state are required")
	}
	key := executionKey{ShardID: shardID, NamespaceID: snapshot.NamespaceID, WorkflowID: snapshot.WorkflowID, RunID: snapshot.RunID}
	doc := executionDocument{ID: key, Info: toStoredBlob(snapshot.ExecutionInfoBlob), State: toStoredBlob(snapshot.ExecutionStateBlob), Checksum: toStoredBlob(snapshot.Checksum), NextEventID: snapshot.NextEventID, DBRecordVersion: snapshot.DBRecordVersion}
	if _, err := s.executions.InsertOne(ctx, doc); err != nil {
		if mongo.IsDuplicateKeyError(err) {
			return &persistence.WorkflowConditionFailedError{Msg: "workflow execution already exists"}
		}
		return err
	}
	var docs []any
	appendBlob := func(kind, id string, blob *commonpb.DataBlob) {
		docs = append(docs, componentDocument{ID: componentKey{Execution: key, Kind: kind, ID: id}, Data: toStoredBlob(blob)})
	}
	for id, blob := range snapshot.ActivityInfos {
		appendBlob("activity", strconv.FormatInt(id, 10), blob)
	}
	for id, blob := range snapshot.TimerInfos {
		appendBlob("timer", id, blob)
	}
	for id, blob := range snapshot.ChildExecutionInfos {
		appendBlob("child", strconv.FormatInt(id, 10), blob)
	}
	for id, blob := range snapshot.RequestCancelInfos {
		appendBlob("cancel", strconv.FormatInt(id, 10), blob)
	}
	for id, blob := range snapshot.SignalInfos {
		appendBlob("signal", strconv.FormatInt(id, 10), blob)
	}
	for id, node := range snapshot.ChasmNodes {
		if node.CassandraBlob != nil {
			return serviceerror.NewInvalidArgument("Cassandra CHASM blob cannot be stored in MongoDB")
		}
		docs = append(docs, componentDocument{ID: componentKey{Execution: key, Kind: "chasm", ID: id}, Data: toStoredBlob(node.Data), Metadata: toStoredBlob(node.Metadata)})
	}
	for id := range snapshot.SignalRequestedIDs {
		appendBlob("signal_requested", id, nil)
	}
	if len(docs) > 0 {
		if _, err := s.components.InsertMany(ctx, docs); err != nil {
			return err
		}
	}
	return nil
}
