package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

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

type (
	nexusStore    struct{ endpoints, metadata *mongo.Collection }
	nexusDocument struct {
		ID       string `bson:"_id"`
		Version  int64  `bson:"version"`
		Data     []byte `bson:"data"`
		Encoding string `bson:"encoding"`
	}
)

var _ persistence.NexusEndpointStore = (*nexusStore)(nil)

func (*nexusStore) Close()          {}
func (*nexusStore) GetName() string { return "mongodb" }
func nexusID(id string) (string, error) {
	b, err := primitives.ParseUUID(id)
	if err != nil {
		return "", serviceerror.NewInternalf("unable to parse endpoint ID as UUID: %v", err)
	}
	return primitives.UUIDString(b), nil
}

func (s *nexusStore) transaction(ctx context.Context, fn func(context.Context) error) error {
	session, err := s.metadata.Database().Client().StartSession()
	if err != nil {
		return serviceerror.NewUnavailable(err.Error())
	}
	defer session.EndSession(ctx)
	opts := options.Transaction().SetReadConcern(readconcern.Snapshot()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	_, err = session.WithTransaction(ctx, func(tx context.Context) (any, error) { return nil, fn(tx) }, opts)
	return err
}

func (s *nexusStore) advance(ctx context.Context, version int64) error {
	if version == 0 {
		_, err := s.metadata.InsertOne(ctx, bson.D{{Key: "_id", Value: "table"}, {Key: "version", Value: int64(1)}})
		if mongo.IsDuplicateKeyError(err) {
			return persistence.ErrNexusTableVersionConflict
		}
		return err
	}
	result, err := s.metadata.UpdateOne(ctx, bson.D{{Key: "_id", Value: "table"}, {Key: "version", Value: version}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "version", Value: int64(1)}}}})
	if err != nil {
		return err
	}
	if result.MatchedCount != 1 {
		return persistence.ErrNexusTableVersionConflict
	}
	return nil
}

func (s *nexusStore) CreateOrUpdateNexusEndpoint(ctx context.Context, req *persistence.InternalCreateOrUpdateNexusEndpointRequest) error {
	id, err := nexusID(req.Endpoint.ID)
	if err != nil {
		return err
	}
	if req.Endpoint.Data == nil {
		return serviceerror.NewInvalidArgument("endpoint data is required")
	}
	return s.transaction(ctx, func(tx context.Context) error {
		if err := s.advance(tx, req.LastKnownTableVersion); err != nil {
			return err
		}
		doc := nexusDocument{ID: id, Version: req.Endpoint.Version + 1, Data: req.Endpoint.Data.GetData(), Encoding: req.Endpoint.Data.GetEncodingType().String()}
		if req.Endpoint.Version == 0 {
			_, err := s.endpoints.InsertOne(tx, doc)
			if mongo.IsDuplicateKeyError(err) {
				return persistence.ErrNexusEndpointVersionConflict
			}
			return err
		}
		result, err := s.endpoints.ReplaceOne(tx, bson.D{{Key: "_id", Value: id}, {Key: "version", Value: req.Endpoint.Version}}, doc)
		if err != nil {
			return err
		}
		if result.MatchedCount != 1 {
			return persistence.ErrNexusEndpointVersionConflict
		}
		return nil
	})
}

func (s *nexusStore) DeleteNexusEndpoint(ctx context.Context, req *persistence.DeleteNexusEndpointRequest) error {
	id, err := nexusID(req.ID)
	if err != nil {
		return err
	}
	return s.transaction(ctx, func(tx context.Context) error {
		if err := s.advance(tx, req.LastKnownTableVersion); err != nil {
			return err
		}
		result, err := s.endpoints.DeleteOne(tx, bson.D{{Key: "_id", Value: id}})
		if err != nil {
			return err
		}
		if result.DeletedCount == 0 {
			return serviceerror.NewNotFoundf("nexus endpoint not found for ID: %v", id)
		}
		return nil
	})
}

func (s *nexusStore) GetNexusEndpoint(ctx context.Context, req *persistence.GetNexusEndpointRequest) (*persistence.InternalNexusEndpoint, error) {
	id, err := nexusID(req.ID)
	if err != nil {
		return nil, err
	}
	var doc nexusDocument
	err = s.endpoints.FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, serviceerror.NewNotFoundf("Nexus endpoint with ID `%v` not found", id)
	}
	if err != nil {
		return nil, serviceerror.NewUnavailable(err.Error())
	}
	return &persistence.InternalNexusEndpoint{ID: doc.ID, Version: doc.Version, Data: persistence.NewDataBlob(doc.Data, doc.Encoding)}, nil
}

func (s *nexusStore) ListNexusEndpoints(ctx context.Context, req *persistence.ListNexusEndpointsRequest) (*persistence.InternalListNexusEndpointsResponse, error) {
	var token struct{ LastID string }
	if len(req.NextPageToken) > 0 {
		if err := json.Unmarshal(req.NextPageToken, &token); err != nil {
			return nil, serviceerror.NewInvalidArgument(fmt.Sprintf("invalid page token: %v", err))
		}
		if _, err := nexusID(token.LastID); err != nil {
			return nil, err
		}
	}
	resp := &persistence.InternalListNexusEndpointsResponse{}
	err := s.transaction(ctx, func(tx context.Context) error {
		var metadata struct {
			Version int64 `bson:"version"`
		}
		err := s.metadata.FindOne(tx, bson.D{{Key: "_id", Value: "table"}}).Decode(&metadata)
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return err
		}
		resp.TableVersion = metadata.Version
		if req.LastKnownTableVersion != 0 && req.LastKnownTableVersion != metadata.Version {
			return persistence.ErrNexusTableVersionConflict
		}
		if req.PageSize <= 0 {
			return nil
		}
		cursor, err := s.endpoints.Find(tx, bson.D{{Key: "_id", Value: bson.D{{Key: "$gt", Value: token.LastID}}}}, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetLimit(int64(req.PageSize)))
		if err != nil {
			return err
		}
		defer func() { _ = cursor.Close(tx) }()
		resp.Endpoints = nil
		resp.NextPageToken = nil
		for cursor.Next(tx) {
			var doc nexusDocument
			if err := cursor.Decode(&doc); err != nil {
				return err
			}
			resp.Endpoints = append(resp.Endpoints, persistence.InternalNexusEndpoint{ID: doc.ID, Version: doc.Version, Data: persistence.NewDataBlob(doc.Data, doc.Encoding)})
		}
		if err := cursor.Err(); err != nil {
			return err
		}
		if len(resp.Endpoints) == req.PageSize {
			data, err := json.Marshal(struct{ LastID string }{resp.Endpoints[len(resp.Endpoints)-1].ID})
			if err != nil {
				return err
			}
			resp.NextPageToken = data
		}
		return nil
	})
	return resp, err
}
