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
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/persistence"
)

func TestShardStore(t *testing.T) {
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
	db := client.Database("temporal_shard_test_" + bson.NewObjectID().Hex())
	defer func() { require.NoError(t, db.Drop(context.Background())) }()
	factory := (&Factory{}).NewFactory(config.CustomDatastoreConfig{Name: "mongodb", IndexName: "test", Options: map[string]any{"uri": uri, "database": db.Name()}}, nil, "test", nil, nil, nil)
	defer factory.Close()
	_, err = factory.NewShardStore()
	require.ErrorContains(t, err, "shard schema is not ready")
	require.NoError(t, InitializeSchema(ctx, db))
	s, err := factory.NewShardStore()
	require.NoError(t, err)
	require.Equal(t, "test", s.GetClusterName())
	_, err = s.GetOrCreateShard(ctx, &persistence.InternalGetOrCreateShardRequest{ShardID: 1})
	var notFound *serviceerror.NotFound
	require.ErrorAs(t, err, &notFound)
	blob := &commonpb.DataBlob{Data: []byte("first"), EncodingType: enumspb.ENCODING_TYPE_PROTO3}
	created, err := s.GetOrCreateShard(ctx, &persistence.InternalGetOrCreateShardRequest{ShardID: 1, CreateShardInfo: func() (int64, *commonpb.DataBlob, error) { return 1, blob, nil }})
	require.NoError(t, err)
	require.Equal(t, blob, created.ShardInfo)
	updated := &commonpb.DataBlob{Data: []byte("second"), EncodingType: enumspb.ENCODING_TYPE_PROTO3}
	require.NoError(t, s.UpdateShard(ctx, &persistence.InternalUpdateShardRequest{ShardID: 1, PreviousRangeID: 1, RangeID: 2, ShardInfo: updated}))
	require.NoError(t, s.AssertShardOwnership(ctx, &persistence.AssertShardOwnershipRequest{ShardID: 1, RangeID: 2}))
	err = s.UpdateShard(ctx, &persistence.InternalUpdateShardRequest{ShardID: 1, PreviousRangeID: 1, RangeID: 3, ShardInfo: blob})
	var lost *persistence.ShardOwnershipLostError
	require.ErrorAs(t, err, &lost)
	read, err := s.GetOrCreateShard(ctx, &persistence.InternalGetOrCreateShardRequest{ShardID: 1})
	require.NoError(t, err)
	require.Equal(t, updated, read.ShardInfo)

	var wg sync.WaitGroup
	results := make(chan error, 2)
	for _, next := range []int64{3, 4} {
		wg.Go(func() {
			results <- s.UpdateShard(ctx, &persistence.InternalUpdateShardRequest{ShardID: 1, PreviousRangeID: 2, RangeID: next, ShardInfo: updated})
		})
	}
	wg.Wait()
	close(results)
	succeeded, failed := 0, 0
	for err := range results {
		if err == nil {
			succeeded++
		} else {
			require.ErrorAs(t, err, &lost)
			failed++
		}
	}
	require.Equal(t, 1, succeeded)
	require.Equal(t, 1, failed)
}
