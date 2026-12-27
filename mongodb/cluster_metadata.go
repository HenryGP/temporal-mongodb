package mongodb

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
)

// clusterMetadataRecords implements the versioned cluster metadata records.
// Membership and pagination are separate parts of ClusterMetadataStore.
type clusterMetadataRecords struct {
	collection *mongo.Collection
}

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
