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
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
)

func TestClusterMetadataRecords(t *testing.T) {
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
	db := client.Database("temporal_cluster_test_" + bson.NewObjectID().Hex())
	defer func() { require.NoError(t, db.Drop(context.Background())) }()
	store := &clusterMetadataRecords{collection: db.Collection("cluster_metadata")}
	get := &persistence.InternalGetClusterMetadataRequest{ClusterName: "active"}
	_, err = store.GetClusterMetadata(ctx, get)
	var notFound *serviceerror.NotFound
	require.ErrorAs(t, err, &notFound)
	blob := &commonpb.DataBlob{Data: []byte("metadata"), EncodingType: enumspb.ENCODING_TYPE_PROTO3}
	save := &persistence.InternalSaveClusterMetadataRequest{ClusterName: "active", ClusterMetadata: blob}
	ok, err := store.SaveClusterMetadata(ctx, save)
	require.NoError(t, err)
	require.True(t, ok)
	_, err = store.SaveClusterMetadata(ctx, save)
	require.Error(t, err)
	read, err := store.GetClusterMetadata(ctx, get)
	require.NoError(t, err)
	require.Equal(t, &persistence.InternalGetClusterMetadataResponse{ClusterMetadata: blob, Version: 1}, read)
	save.Version = 1
	ok, err = store.SaveClusterMetadata(ctx, save)
	require.NoError(t, err)
	require.True(t, ok)
	_, err = store.SaveClusterMetadata(ctx, save)
	require.Error(t, err)
	require.NoError(t, store.DeleteClusterMetadata(ctx, &persistence.InternalDeleteClusterMetadataRequest{ClusterName: "active"}))
	_, err = store.GetClusterMetadata(ctx, get)
	require.ErrorAs(t, err, &notFound)
}
