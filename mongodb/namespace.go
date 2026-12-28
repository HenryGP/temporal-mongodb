package mongodb

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/primitives"
)

// namespaceRecords implements the namespace metadata store.
type namespaceRecords struct {
	collection *mongo.Collection
	metadata   *mongo.Collection
}

var _ persistence.MetadataStore = (*namespaceRecords)(nil)

func (*namespaceRecords) Close() {}

func (*namespaceRecords) GetName() string { return "mongodb" }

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

func (s *namespaceRecords) CreateNamespace(ctx context.Context, req *persistence.InternalCreateNamespaceRequest) (*persistence.CreateNamespaceResponse, error) {
	id, err := primitives.ParseUUID(req.ID)
	if err != nil {
		return nil, err
	}
	if len(id) == 0 || req.Name == "" || req.Namespace == nil {
		return nil, serviceerror.NewInvalidArgument("namespace ID, name, and data are required")
	}
	session, err := s.collection.Database().Client().StartSession()
	if err != nil {
		return nil, serviceerror.NewUnavailablef("CreateNamespace: %v", err)
	}
	defer session.EndSession(ctx)
	transactionOptions := options.Transaction().SetReadConcern(readconcern.Snapshot()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	_, err = session.WithTransaction(ctx, func(tx context.Context) (any, error) {
		var metadata struct {
			NotificationVersion int64 `bson:"notification_version"`
		}
		filter := bson.D{{Key: "_id", Value: "global"}, {Key: "notification_version", Value: bson.D{{Key: "$gte", Value: int64(1)}}}}
		err := s.metadata.FindOneAndUpdate(tx, filter, bson.D{{Key: "$inc", Value: bson.D{{Key: "notification_version", Value: int64(1)}}}}, options.FindOneAndUpdate().SetReturnDocument(options.Before)).Decode(&metadata)
		if err != nil {
			return nil, err
		}
		doc := namespaceDocument{ID: id, Name: req.Name, Data: req.Namespace.GetData(), Encoding: req.Namespace.GetEncodingType().String(), IsGlobal: req.IsGlobal, NotificationVersion: metadata.NotificationVersion}
		_, err = s.collection.InsertOne(tx, doc)
		return nil, err
	}, transactionOptions)
	if mongo.IsDuplicateKeyError(err) {
		return nil, serviceerror.NewNamespaceAlreadyExistsf("name: %v", req.Name)
	}
	if err != nil {
		return nil, serviceerror.NewUnavailablef("CreateNamespace: %v", err)
	}
	return &persistence.CreateNamespaceResponse{ID: req.ID}, nil
}

func (s *namespaceRecords) UpdateNamespace(ctx context.Context, req *persistence.InternalUpdateNamespaceRequest) error {
	return s.updateNamespace(ctx, req)
}

func (s *namespaceRecords) RenameNamespace(ctx context.Context, req *persistence.InternalRenameNamespaceRequest) error {
	if req == nil {
		return serviceerror.NewInvalidArgument("namespace update is required")
	}
	err := s.updateNamespace(ctx, req.InternalUpdateNamespaceRequest)
	var exists *serviceerror.NamespaceAlreadyExists
	if errors.As(err, &exists) {
		return serviceerror.NewUnavailable("RenameNamespace: namespace name already exists")
	}
	return err
}

func (s *namespaceRecords) updateNamespace(ctx context.Context, req *persistence.InternalUpdateNamespaceRequest) error {
	if req == nil || req.Id == "" || req.Name == "" || req.Namespace == nil || req.NotificationVersion < 1 {
		return serviceerror.NewInvalidArgument("namespace ID, name, data, and notification version are required")
	}
	id, err := primitives.ParseUUID(req.Id)
	if err != nil {
		return err
	}
	session, err := s.collection.Database().Client().StartSession()
	if err != nil {
		return serviceerror.NewUnavailablef("UpdateNamespace: %v", err)
	}
	defer session.EndSession(ctx)
	transactionOptions := options.Transaction().SetReadConcern(readconcern.Snapshot()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	_, err = session.WithTransaction(ctx, func(tx context.Context) (any, error) {
		filter := bson.D{{Key: "_id", Value: "global"}, {Key: "notification_version", Value: req.NotificationVersion}}
		result, err := s.metadata.UpdateOne(tx, filter, bson.D{{Key: "$inc", Value: bson.D{{Key: "notification_version", Value: int64(1)}}}})
		if err != nil {
			return nil, err
		}
		if result.MatchedCount != 1 {
			return nil, serviceerror.NewUnavailable("UpdateNamespace: notification version mismatch")
		}
		doc := namespaceDocument{ID: id, Name: req.Name, Data: req.Namespace.GetData(), Encoding: req.Namespace.GetEncodingType().String(), IsGlobal: req.IsGlobal, NotificationVersion: req.NotificationVersion}
		result, err = s.collection.ReplaceOne(tx, bson.D{{Key: "_id", Value: []byte(id)}}, doc)
		if err != nil {
			return nil, err
		}
		if result.MatchedCount != 1 {
			return nil, serviceerror.NewUnavailable("UpdateNamespace: namespace does not exist")
		}
		return nil, nil
	}, transactionOptions)
	if mongo.IsDuplicateKeyError(err) {
		return serviceerror.NewNamespaceAlreadyExistsf("name: %v", req.Name)
	}
	if err != nil {
		return serviceerror.NewUnavailablef("UpdateNamespace: %v", err)
	}
	return nil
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

func (s *namespaceRecords) DeleteNamespace(ctx context.Context, req *persistence.DeleteNamespaceRequest) error {
	if req == nil || req.ID == "" {
		return serviceerror.NewInvalidArgument("namespace ID is required")
	}
	id, err := primitives.ParseUUID(req.ID)
	if err != nil {
		return err
	}
	_, err = s.collection.DeleteOne(ctx, bson.D{{Key: "_id", Value: []byte(id)}})
	if err != nil {
		return serviceerror.NewUnavailablef("DeleteNamespace: %v", err)
	}
	return nil
}

func (s *namespaceRecords) DeleteNamespaceByName(ctx context.Context, req *persistence.DeleteNamespaceByNameRequest) error {
	if req == nil || req.Name == "" {
		return serviceerror.NewInvalidArgument("namespace name is required")
	}
	_, err := s.collection.DeleteOne(ctx, bson.D{{Key: "name", Value: req.Name}})
	if err != nil {
		return serviceerror.NewUnavailablef("DeleteNamespaceByName: %v", err)
	}
	return nil
}

func (s *namespaceRecords) GetMetadata(ctx context.Context) (*persistence.GetMetadataResponse, error) {
	var metadata struct {
		NotificationVersion *int64 `bson:"notification_version"`
	}
	err := s.metadata.FindOne(ctx, bson.D{{Key: "_id", Value: "global"}}).Decode(&metadata)
	if err != nil {
		return nil, serviceerror.NewUnavailablef("GetMetadata: %v", err)
	}
	if metadata.NotificationVersion == nil || *metadata.NotificationVersion < 1 {
		return nil, serviceerror.NewUnavailable("GetMetadata: invalid namespace notification version")
	}
	return &persistence.GetMetadataResponse{NotificationVersion: *metadata.NotificationVersion}, nil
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
