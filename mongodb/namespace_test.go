package mongodb

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/primitives"
)

func TestNamespaceReads(t *testing.T) {
	t.Parallel()
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Disconnect(context.Background())) }()
	db := client.Database("temporal_namespace_test_" + bson.NewObjectID().Hex())
	defer func() { require.NoError(t, db.Drop(context.Background())) }()
	s := &namespaceRecords{collection: db.Collection("namespaces")}
	id := "00000000-0000-0000-0000-000000000001"
	id2 := "00000000-0000-0000-0000-000000000002"
	_, err = s.collection.InsertMany(ctx, []any{
		namespaceDocument{ID: primitives.MustParseUUID(id), Name: "first", Data: []byte("data"), Encoding: enumspb.ENCODING_TYPE_PROTO3.String(), IsGlobal: true, NotificationVersion: 4},
		namespaceDocument{ID: primitives.MustParseUUID(id2), Name: "second", Data: []byte("other"), Encoding: enumspb.ENCODING_TYPE_PROTO3.String()},
	})
	require.NoError(t, err)
	byID, err := s.GetNamespace(ctx, &persistence.GetNamespaceRequest{ID: id})
	require.NoError(t, err)
	byName, err := s.GetNamespace(ctx, &persistence.GetNamespaceRequest{Name: "first"})
	require.NoError(t, err)
	require.Equal(t, byID, byName)
	require.Equal(t, int64(4), byID.NotificationVersion)
	require.True(t, byID.IsGlobal)
	require.Equal(t, []byte("data"), byID.Namespace.GetData())
	_, err = s.GetNamespace(ctx, &persistence.GetNamespaceRequest{})
	var invalid *serviceerror.InvalidArgument
	require.ErrorAs(t, err, &invalid)
	_, err = s.GetNamespace(ctx, &persistence.GetNamespaceRequest{Name: "missing"})
	var notFound *serviceerror.NamespaceNotFound
	require.ErrorAs(t, err, &notFound)
	page, err := s.ListNamespaces(ctx, &persistence.InternalListNamespacesRequest{PageSize: 1})
	require.NoError(t, err)
	require.Equal(t, byID, page.Namespaces[0])
	require.Equal(t, []byte(primitives.MustParseUUID(id)), page.NextPageToken)
	next, err := s.ListNamespaces(ctx, &persistence.InternalListNamespacesRequest{PageSize: 1, NextPageToken: page.NextPageToken})
	require.NoError(t, err)
	require.Len(t, next.Namespaces, 1)
	require.Equal(t, []byte("other"), next.Namespaces[0].Namespace.GetData())
	_, err = s.ListNamespaces(ctx, &persistence.InternalListNamespacesRequest{PageSize: 1, NextPageToken: []byte("bad")})
	require.ErrorAs(t, err, &invalid)
}

func TestCreateNamespace(t *testing.T) {
	t.Parallel()
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Disconnect(context.Background())) }()
	db := client.Database("temporal_namespace_write_test_" + bson.NewObjectID().Hex())
	defer func() { require.NoError(t, db.Drop(context.Background())) }()
	require.NoError(t, InitializeSchema(ctx, db))
	s := &namespaceRecords{collection: db.Collection("namespaces"), metadata: db.Collection("namespace_metadata")}
	blob := &commonpb.DataBlob{Data: []byte("namespace"), EncodingType: enumspb.ENCODING_TYPE_PROTO3}
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for _, id := range []string{"00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002"} {
		wg.Go(func() {
			_, err := s.CreateNamespace(ctx, &persistence.InternalCreateNamespaceRequest{ID: id, Name: "shared", Namespace: blob})
			results <- err
		})
	}
	wg.Wait()
	close(results)
	successes, conflicts := 0, 0
	for err := range results {
		if err == nil {
			successes++
		} else {
			var exists *serviceerror.NamespaceAlreadyExists
			require.ErrorAs(t, err, &exists)
			conflicts++
		}
	}
	require.Equal(t, 1, successes)
	require.Equal(t, 1, conflicts)
	got, err := s.GetNamespace(ctx, &persistence.GetNamespaceRequest{Name: "shared"})
	require.NoError(t, err)
	require.Equal(t, int64(1), got.NotificationVersion)
	var metadata struct {
		NotificationVersion int64 `bson:"notification_version"`
	}
	require.NoError(t, s.metadata.FindOne(ctx, bson.D{{Key: "_id", Value: "global"}}).Decode(&metadata))
	require.Equal(t, int64(2), metadata.NotificationVersion)
}

func TestUpdateNamespace(t *testing.T) {
	t.Parallel()
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Disconnect(context.Background())) }()
	db := client.Database("temporal_namespace_update_test_" + bson.NewObjectID().Hex())
	defer func() { require.NoError(t, db.Drop(context.Background())) }()
	require.NoError(t, InitializeSchema(ctx, db))
	s := &namespaceRecords{collection: db.Collection("namespaces"), metadata: db.Collection("namespace_metadata")}
	firstID := "00000000-0000-0000-0000-000000000001"
	secondID := "00000000-0000-0000-0000-000000000002"
	blob := &commonpb.DataBlob{Data: []byte("original"), EncodingType: enumspb.ENCODING_TYPE_PROTO3}
	_, err = s.CreateNamespace(ctx, &persistence.InternalCreateNamespaceRequest{ID: firstID, Name: "first", Namespace: blob})
	require.NoError(t, err)
	_, err = s.CreateNamespace(ctx, &persistence.InternalCreateNamespaceRequest{ID: secondID, Name: "second", Namespace: blob})
	require.NoError(t, err)
	updated := &commonpb.DataBlob{Data: []byte("updated"), EncodingType: enumspb.ENCODING_TYPE_PROTO3}
	update := &persistence.InternalUpdateNamespaceRequest{Id: firstID, Name: "first", Namespace: updated, NotificationVersion: 3, IsGlobal: true}
	require.NoError(t, s.UpdateNamespace(ctx, update))
	require.ErrorContains(t, s.UpdateNamespace(ctx, update), "notification version mismatch")
	got, err := s.GetNamespace(ctx, &persistence.GetNamespaceRequest{ID: firstID})
	require.NoError(t, err)
	require.Equal(t, &persistence.InternalGetNamespaceResponse{Namespace: updated, IsGlobal: true, NotificationVersion: 3}, got)

	update.Name = "second"
	update.NotificationVersion = 4
	var exists *serviceerror.NamespaceAlreadyExists
	require.ErrorAs(t, s.RenameNamespace(ctx, &persistence.InternalRenameNamespaceRequest{InternalUpdateNamespaceRequest: update, PreviousName: "first"}), &exists)
	update.Name = "renamed"
	require.NoError(t, s.RenameNamespace(ctx, &persistence.InternalRenameNamespaceRequest{InternalUpdateNamespaceRequest: update, PreviousName: "first"}))
	_, err = s.GetNamespace(ctx, &persistence.GetNamespaceRequest{Name: "first"})
	var notFound *serviceerror.NamespaceNotFound
	require.ErrorAs(t, err, &notFound)
	got, err = s.GetNamespace(ctx, &persistence.GetNamespaceRequest{Name: "renamed"})
	require.NoError(t, err)
	require.Equal(t, int64(4), got.NotificationVersion)

	var metadata struct {
		NotificationVersion int64 `bson:"notification_version"`
	}
	require.NoError(t, s.metadata.FindOne(ctx, bson.D{{Key: "_id", Value: "global"}}).Decode(&metadata))
	require.Equal(t, int64(5), metadata.NotificationVersion)

	results := make(chan error, 2)
	var wg sync.WaitGroup
	for _, candidate := range []struct{ id, name string }{{firstID, "renamed"}, {secondID, "second"}} {
		wg.Go(func() {
			results <- s.UpdateNamespace(ctx, &persistence.InternalUpdateNamespaceRequest{Id: candidate.id, Name: candidate.name, Namespace: updated, NotificationVersion: 5})
		})
	}
	wg.Wait()
	close(results)
	succeeded, failed := 0, 0
	for err := range results {
		if err == nil {
			succeeded++
		} else {
			require.ErrorContains(t, err, "notification version mismatch")
			failed++
		}
	}
	require.Equal(t, 1, succeeded)
	require.Equal(t, 1, failed)
	require.NoError(t, s.metadata.FindOne(ctx, bson.D{{Key: "_id", Value: "global"}}).Decode(&metadata))
	require.Equal(t, int64(6), metadata.NotificationVersion)
}

func TestDeleteNamespaceAndGetMetadata(t *testing.T) {
	t.Parallel()
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Disconnect(context.Background())) }()
	db := client.Database("temporal_namespace_delete_test_" + bson.NewObjectID().Hex())
	defer func() { require.NoError(t, db.Drop(context.Background())) }()
	s := &namespaceRecords{collection: db.Collection("namespaces"), metadata: db.Collection("namespace_metadata")}
	_, err = s.GetMetadata(ctx)
	require.Error(t, err)
	require.NoError(t, InitializeSchema(ctx, db))
	metadata, err := s.GetMetadata(ctx)
	require.NoError(t, err)
	require.Equal(t, &persistence.GetMetadataResponse{NotificationVersion: 1}, metadata)
	blob := &commonpb.DataBlob{Data: []byte("namespace"), EncodingType: enumspb.ENCODING_TYPE_PROTO3}
	firstID := "00000000-0000-0000-0000-000000000001"
	secondID := "00000000-0000-0000-0000-000000000002"
	_, err = s.CreateNamespace(ctx, &persistence.InternalCreateNamespaceRequest{ID: firstID, Name: "first", Namespace: blob})
	require.NoError(t, err)
	_, err = s.CreateNamespace(ctx, &persistence.InternalCreateNamespaceRequest{ID: secondID, Name: "second", Namespace: blob})
	require.NoError(t, err)
	require.NoError(t, s.DeleteNamespace(ctx, &persistence.DeleteNamespaceRequest{ID: firstID}))
	require.NoError(t, s.DeleteNamespace(ctx, &persistence.DeleteNamespaceRequest{ID: firstID}))
	_, err = s.GetNamespace(ctx, &persistence.GetNamespaceRequest{ID: firstID})
	var notFound *serviceerror.NamespaceNotFound
	require.ErrorAs(t, err, &notFound)
	require.NoError(t, s.DeleteNamespaceByName(ctx, &persistence.DeleteNamespaceByNameRequest{Name: "second"}))
	require.NoError(t, s.DeleteNamespaceByName(ctx, &persistence.DeleteNamespaceByNameRequest{Name: "second"}))
	_, err = s.GetNamespace(ctx, &persistence.GetNamespaceRequest{ID: secondID})
	require.ErrorAs(t, err, &notFound)
	metadata, err = s.GetMetadata(ctx)
	require.NoError(t, err)
	require.Equal(t, &persistence.GetMetadataResponse{NotificationVersion: 3}, metadata)
	var invalid *serviceerror.InvalidArgument
	require.ErrorAs(t, s.DeleteNamespace(ctx, &persistence.DeleteNamespaceRequest{}), &invalid)
	require.ErrorAs(t, s.DeleteNamespaceByName(ctx, &persistence.DeleteNamespaceByNameRequest{}), &invalid)
}
