package mongodb

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/primitives"
)

// namespaceRecords implements the read paths of the namespace metadata store.
// The factory must not expose the store until its write paths are implemented.
type namespaceRecords struct {
	collection *mongo.Collection
}

type namespaceDocument struct {
	ID                  []byte `bson:"_id"`
	Name                string `bson:"name"`
	Data                []byte `bson:"data"`
	Encoding            string `bson:"encoding"`
	IsGlobal            bool   `bson:"is_global"`
	NotificationVersion int64  `bson:"notification_version"`
}

func (d namespaceDocument) response() *persistence.InternalGetNamespaceResponse {
	return &persistence.InternalGetNamespaceResponse{
		Namespace: persistence.NewDataBlob(d.Data, d.Encoding), IsGlobal: d.IsGlobal, NotificationVersion: d.NotificationVersion,
	}
}

func (s *namespaceRecords) GetNamespace(ctx context.Context, req *persistence.GetNamespaceRequest) (*persistence.InternalGetNamespaceResponse, error) {
	id, err := primitives.ParseUUID(req.ID)
	if err != nil {
		return nil, err
	}
	if (req.Name == "") == (req.ID == "") {
		return nil, serviceerror.NewInvalidArgument("GetNamespace requires exactly one of ID or name")
	}
	filter := bson.D{{Key: "name", Value: req.Name}}
	identity := req.Name
	if req.ID != "" {
		filter = bson.D{{Key: "_id", Value: []byte(id)}}
		identity = req.ID
	}
	var doc namespaceDocument
	err = s.collection.FindOne(ctx, filter).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, serviceerror.NewNamespaceNotFound(identity)
	}
	if err != nil {
		return nil, serviceerror.NewUnavailablef("GetNamespace: %v", err)
	}
	return doc.response(), nil
}

func (s *namespaceRecords) ListNamespaces(ctx context.Context, req *persistence.InternalListNamespacesRequest) (*persistence.InternalListNamespacesResponse, error) {
	if req.PageSize <= 0 {
		return nil, serviceerror.NewInvalidArgument("page size must be positive")
	}
	filter := bson.D{}
	if len(req.NextPageToken) > 0 {
		if len(req.NextPageToken) != 16 {
			return nil, serviceerror.NewInvalidArgument("invalid namespace page token")
		}
		filter = append(filter, bson.E{Key: "_id", Value: bson.D{{Key: "$gt", Value: req.NextPageToken}}})
	}
	cursor, err := s.collection.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetLimit(int64(req.PageSize)))
	if err != nil {
		return nil, serviceerror.NewUnavailablef("ListNamespaces: %v", err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	resp := &persistence.InternalListNamespacesResponse{}
	var lastID []byte
	for cursor.Next(ctx) {
		var doc namespaceDocument
		if err := cursor.Decode(&doc); err != nil {
			return nil, serviceerror.NewUnavailablef("ListNamespaces: %v", err)
		}
		resp.Namespaces = append(resp.Namespaces, doc.response())
		lastID = doc.ID
	}
	if err := cursor.Err(); err != nil {
		return nil, serviceerror.NewUnavailablef("ListNamespaces: %v", err)
	}
	if len(resp.Namespaces) == req.PageSize {
		resp.NextPageToken = lastID
	}
	return resp, nil
}
