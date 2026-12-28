package mongodb

import (
	"context"
	"errors"
	"strconv"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
)

//nolint:unused // Used by the execution read path while the store is incomplete.
type executionKey struct {
	ShardID     int32  `bson:"shard_id"`
	NamespaceID string `bson:"namespace_id"`
	WorkflowID  string `bson:"workflow_id"`
	RunID       string `bson:"run_id"`
}

//nolint:unused // Used by the execution read path while the store is incomplete.
type storedBlob struct {
	Data     []byte `bson:"data"`
	Encoding string `bson:"encoding"`
}

//nolint:unused // Used by the execution read path while the store is incomplete.
func (b *storedBlob) blob() *commonpb.DataBlob {
	if b == nil {
		return nil
	}
	return persistence.NewDataBlob(b.Data, b.Encoding)
}

//nolint:unused // Used by the execution read path while the store is incomplete.
type executionDocument struct {
	ID                    executionKey `bson:"_id"`
	Info                  *storedBlob  `bson:"info"`
	State                 *storedBlob  `bson:"state"`
	Checksum              *storedBlob  `bson:"checksum"`
	NextEventID           int64        `bson:"next_event_id"`
	DBRecordVersion       int64        `bson:"db_record_version"`
	BufferedEventSequence int64        `bson:"buffered_event_sequence"`
}

//nolint:unused // Used by the execution read path while the store is incomplete.
type componentKey struct {
	Execution executionKey `bson:"execution"`
	Kind      string       `bson:"kind"`
	ID        string       `bson:"id"`
}

//nolint:unused // Used by the execution read path while the store is incomplete.
type componentDocument struct {
	ID       componentKey `bson:"_id"`
	Data     *storedBlob  `bson:"data"`
	Metadata *storedBlob  `bson:"metadata"`
}

//nolint:unused // The factory enables the execution store after the full interface is implemented.
func (s *executionRecords) GetWorkflowExecution(ctx context.Context, req *persistence.GetWorkflowExecutionRequest) (*persistence.InternalGetWorkflowExecutionResponse, error) {
	if req == nil {
		return nil, serviceerror.NewInvalidArgument("workflow execution request is required")
	}
	key := executionKey{ShardID: req.ShardID, NamespaceID: req.NamespaceID, WorkflowID: req.WorkflowID, RunID: req.RunID}
	session, err := s.executions.Database().Client().StartSession()
	if err != nil {
		return nil, serviceerror.NewUnavailablef("GetWorkflowExecution: %v", err)
	}
	defer session.EndSession(ctx)
	var response *persistence.InternalGetWorkflowExecutionResponse
	_, err = session.WithTransaction(ctx, func(tx context.Context) (any, error) {
		var doc executionDocument
		err := s.executions.FindOne(tx, bson.D{{Key: "_id", Value: key}}).Decode(&doc)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, serviceerror.NewNotFound("workflow execution not found")
		}
		if err != nil {
			return nil, err
		}
		state := &persistence.InternalWorkflowMutableState{ExecutionInfo: doc.Info.blob(), ExecutionState: doc.State.blob(), Checksum: doc.Checksum.blob(), NextEventID: doc.NextEventID, DBRecordVersion: doc.DBRecordVersion, ActivityInfos: map[int64]*commonpb.DataBlob{}, TimerInfos: map[string]*commonpb.DataBlob{}, ChildExecutionInfos: map[int64]*commonpb.DataBlob{}, RequestCancelInfos: map[int64]*commonpb.DataBlob{}, SignalInfos: map[int64]*commonpb.DataBlob{}, ChasmNodes: map[string]persistence.InternalChasmNode{}}
		cursor, err := s.components.Find(tx, bson.D{{Key: "_id.execution", Value: key}}, options.Find().SetSort(bson.D{{Key: "_id.kind", Value: 1}, {Key: "_id.id", Value: 1}}))
		if err != nil {
			return nil, err
		}
		defer func() { _ = cursor.Close(tx) }()
		for cursor.Next(tx) {
			var component componentDocument
			if err := cursor.Decode(&component); err != nil {
				return nil, err
			}
			switch component.ID.Kind {
			case "activity", "child", "cancel", "signal":
				id, err := strconv.ParseInt(component.ID.ID, 10, 64)
				if err != nil {
					return nil, serviceerror.NewInternal("invalid execution component ID")
				}
				switch component.ID.Kind {
				case "activity":
					state.ActivityInfos[id] = component.Data.blob()
				case "child":
					state.ChildExecutionInfos[id] = component.Data.blob()
				case "cancel":
					state.RequestCancelInfos[id] = component.Data.blob()
				case "signal":
					state.SignalInfos[id] = component.Data.blob()
				}
			case "timer":
				state.TimerInfos[component.ID.ID] = component.Data.blob()
			case "chasm":
				state.ChasmNodes[component.ID.ID] = persistence.InternalChasmNode{Data: component.Data.blob(), Metadata: component.Metadata.blob()}
			case "signal_requested":
				state.SignalRequestedIDs = append(state.SignalRequestedIDs, component.ID.ID)
			case "buffered_event":
				state.BufferedEvents = append(state.BufferedEvents, component.Data.blob())
			default:
				return nil, serviceerror.NewInternalf("unknown execution component kind: %s", component.ID.Kind)
			}
		}
		if err := cursor.Err(); err != nil {
			return nil, err
		}
		response = &persistence.InternalGetWorkflowExecutionResponse{State: state, DBRecordVersion: doc.DBRecordVersion}
		return nil, nil
	}, options.Transaction().SetReadConcern(readconcern.Snapshot()).SetReadPreference(readpref.Primary()))
	if err != nil {
		if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
			return nil, err
		}
		if _, ok := errors.AsType[*serviceerror.Internal](err); ok {
			return nil, err
		}
		return nil, serviceerror.NewUnavailablef("GetWorkflowExecution: %v", err)
	}
	return response, nil
}
