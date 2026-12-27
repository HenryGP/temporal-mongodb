package mongodb

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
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
