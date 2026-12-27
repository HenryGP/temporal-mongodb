package mongodb

import (
	"context"
	"errors"
	"net"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
)

// clusterMetadataRecords implements the versioned cluster metadata records.
// Membership and pagination are separate parts of ClusterMetadataStore.
type clusterMetadataRecords struct {
	collection *mongo.Collection
	members    *mongo.Collection
}

var _ persistence.ClusterMetadataStore = (*clusterMetadataRecords)(nil)

func (*clusterMetadataRecords) Close()          {}
func (*clusterMetadataRecords) GetName() string { return "mongodb" }

type clusterMetadataDocument struct {
	Name     string `bson:"_id"`
	Data     []byte `bson:"data"`
	Encoding string `bson:"encoding"`
	Version  int64  `bson:"version"`
}

func (s *clusterMetadataRecords) GetClusterMetadata(ctx context.Context, req *persistence.InternalGetClusterMetadataRequest) (*persistence.InternalGetClusterMetadataResponse, error) {
	var doc clusterMetadataDocument
	err := s.collection.FindOne(ctx, bson.D{{Key: "_id", Value: req.ClusterName}}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, serviceerror.NewNotFound("cluster metadata not found")
	}
	if err != nil {
		return nil, serviceerror.NewUnavailablef("GetClusterMetadata: %v", err)
	}
	return &persistence.InternalGetClusterMetadataResponse{ClusterMetadata: persistence.NewDataBlob(doc.Data, doc.Encoding), Version: doc.Version}, nil
}

func (s *clusterMetadataRecords) SaveClusterMetadata(ctx context.Context, req *persistence.InternalSaveClusterMetadataRequest) (bool, error) {
	if req.ClusterMetadata == nil {
		return false, serviceerror.NewInvalidArgument("cluster metadata is required")
	}
	doc := clusterMetadataDocument{Name: req.ClusterName, Data: req.ClusterMetadata.Data, Encoding: req.ClusterMetadata.EncodingType.String(), Version: req.Version + 1}
	if req.Version == 0 {
		_, err := s.collection.InsertOne(ctx, doc)
		if mongo.IsDuplicateKeyError(err) {
			return false, serviceerror.NewUnavailable("SaveClusterMetadata encountered concurrent write")
		}
		if err != nil {
			return false, serviceerror.NewUnavailablef("SaveClusterMetadata: %v", err)
		}
		return true, nil
	}
	filter := bson.D{{Key: "_id", Value: req.ClusterName}, {Key: "version", Value: req.Version}}
	result, err := s.collection.ReplaceOne(ctx, filter, doc)
	if err != nil {
		return false, serviceerror.NewUnavailablef("SaveClusterMetadata: %v", err)
	}
	if result.MatchedCount == 0 {
		return false, serviceerror.NewUnavailable("SaveClusterMetadata encountered concurrent write")
	}
	return true, nil
}

func (s *clusterMetadataRecords) DeleteClusterMetadata(ctx context.Context, req *persistence.InternalDeleteClusterMetadataRequest) error {
	_, err := s.collection.DeleteOne(ctx, bson.D{{Key: "_id", Value: req.ClusterName}})
	if err != nil {
		return serviceerror.NewUnavailablef("DeleteClusterMetadata: %v", err)
	}
	return nil
}

func (s *clusterMetadataRecords) ListClusterMetadata(ctx context.Context, req *persistence.InternalListClusterMetadataRequest) (*persistence.InternalListClusterMetadataResponse, error) {
	if req.PageSize <= 0 {
		return nil, serviceerror.NewInvalidArgument("page size must be positive")
	}
	filter := bson.D{}
	if len(req.NextPageToken) > 0 {
		filter = append(filter, bson.E{Key: "_id", Value: bson.D{{Key: "$gt", Value: string(req.NextPageToken)}}})
	}
	cursor, err := s.collection.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetLimit(int64(req.PageSize)))
	if err != nil {
		return nil, serviceerror.NewUnavailablef("ListClusterMetadata: %v", err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	resp := &persistence.InternalListClusterMetadataResponse{}
	var last string
	for cursor.Next(ctx) {
		var doc clusterMetadataDocument
		if err := cursor.Decode(&doc); err != nil {
			return nil, serviceerror.NewUnavailablef("ListClusterMetadata: %v", err)
		}
		last = doc.Name
		resp.ClusterMetadata = append(resp.ClusterMetadata, &persistence.InternalGetClusterMetadataResponse{ClusterMetadata: persistence.NewDataBlob(doc.Data, doc.Encoding), Version: doc.Version})
	}
	if err := cursor.Err(); err != nil {
		return nil, serviceerror.NewUnavailablef("ListClusterMetadata: %v", err)
	}
	if len(resp.ClusterMetadata) == req.PageSize {
		resp.NextPageToken = []byte(last)
	}
	return resp, nil
}

type clusterMemberDocument struct {
	HostID        []byte                  `bson:"_id"`
	Role          persistence.ServiceType `bson:"role"`
	Address       string                  `bson:"address"`
	Port          uint16                  `bson:"port"`
	SessionStart  time.Time               `bson:"session_start"`
	LastHeartbeat time.Time               `bson:"last_heartbeat"`
	RecordExpiry  time.Time               `bson:"record_expiry"`
}

func (s *clusterMetadataRecords) UpsertClusterMembership(ctx context.Context, req *persistence.UpsertClusterMembershipRequest) error {
	now := time.Now().UTC()
	doc := clusterMemberDocument{HostID: req.HostID, Role: req.Role, Address: req.RPCAddress.String(), Port: req.RPCPort, SessionStart: req.SessionStart, LastHeartbeat: now, RecordExpiry: now.Add(req.RecordExpiry)}
	_, err := s.members.ReplaceOne(ctx, bson.D{{Key: "_id", Value: req.HostID}}, doc, options.Replace().SetUpsert(true))
	if err != nil {
		return serviceerror.NewUnavailablef("UpsertClusterMembership: %v", err)
	}
	return nil
}

func (s *clusterMetadataRecords) GetClusterMembers(ctx context.Context, req *persistence.GetClusterMembersRequest) (*persistence.GetClusterMembersResponse, error) {
	if len(req.NextPageToken) != 0 && len(req.NextPageToken) != 16 {
		return nil, serviceerror.NewInternal("page token is corrupted")
	}
	now := time.Now().UTC()
	filter := bson.D{{Key: "record_expiry", Value: bson.D{{Key: "$gt", Value: now}}}}
	if len(req.HostIDEquals) > 0 {
		filter = append(filter, bson.E{Key: "_id", Value: req.HostIDEquals})
	} else if len(req.NextPageToken) > 0 {
		filter = append(filter, bson.E{Key: "_id", Value: bson.D{{Key: "$gt", Value: req.NextPageToken}}})
	}
	if req.RoleEquals != persistence.All {
		filter = append(filter, bson.E{Key: "role", Value: req.RoleEquals})
	}
	if req.RPCAddressEquals != nil {
		filter = append(filter, bson.E{Key: "address", Value: req.RPCAddressEquals.String()})
	}
	if !req.SessionStartedAfter.IsZero() {
		filter = append(filter, bson.E{Key: "session_start", Value: bson.D{{Key: "$gte", Value: req.SessionStartedAfter}}})
	}
	if req.LastHeartbeatWithin > 0 {
		filter = append(filter, bson.E{Key: "last_heartbeat", Value: bson.D{{Key: "$gt", Value: now.Add(-req.LastHeartbeatWithin)}}})
	}
	find := options.Find().SetSort(bson.D{{Key: "_id", Value: 1}})
	if req.PageSize > 0 {
		find.SetLimit(int64(req.PageSize))
	}
	cursor, err := s.members.Find(ctx, filter, find)
	if err != nil {
		return nil, serviceerror.NewUnavailablef("GetClusterMembers: %v", err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	resp := &persistence.GetClusterMembersResponse{ActiveMembers: make([]*persistence.ClusterMember, 0)}
	for cursor.Next(ctx) {
		var doc clusterMemberDocument
		if err := cursor.Decode(&doc); err != nil {
			return nil, serviceerror.NewUnavailablef("GetClusterMembers: %v", err)
		}
		resp.ActiveMembers = append(resp.ActiveMembers, &persistence.ClusterMember{HostID: doc.HostID, Role: doc.Role, RPCAddress: net.ParseIP(doc.Address), RPCPort: doc.Port, SessionStart: doc.SessionStart, LastHeartbeat: doc.LastHeartbeat, RecordExpiry: doc.RecordExpiry})
	}
	if err := cursor.Err(); err != nil {
		return nil, serviceerror.NewUnavailablef("GetClusterMembers: %v", err)
	}
	if req.PageSize > 0 && len(resp.ActiveMembers) == req.PageSize {
		resp.NextPageToken = resp.ActiveMembers[len(resp.ActiveMembers)-1].HostID
	}
	return resp, nil
}

func (s *clusterMetadataRecords) PruneClusterMembership(ctx context.Context, _ *persistence.PruneClusterMembershipRequest) error {
	_, err := s.members.DeleteMany(ctx, bson.D{{Key: "record_expiry", Value: bson.D{{Key: "$lt", Value: time.Now().UTC()}}}})
	if err != nil {
		return serviceerror.NewUnavailablef("PruneClusterMembership: %v", err)
	}
	return nil
}
