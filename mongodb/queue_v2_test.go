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
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/persistence"
)

func TestQueueV2FactoryAndConcurrentEnqueue(t *testing.T) {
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
	db := client.Database("temporal_queue_concurrent_" + bson.NewObjectID().Hex())
	defer func() { require.NoError(t, db.Drop(context.Background())) }()
	factory := (&Factory{}).NewFactory(config.CustomDatastoreConfig{Name: "mongodb", IndexName: "test", Options: map[string]any{"uri": uri, "database": db.Name()}}, nil, "test", nil, nil, nil)
	defer factory.Close()
	_, err = factory.NewQueueV2()
	require.ErrorContains(t, err, "queue schema is not ready")
	require.NoError(t, InitializeSchema(ctx, db))
	queue, err := factory.NewQueueV2()
	require.NoError(t, err)
	_, err = queue.CreateQueue(ctx, &persistence.InternalCreateQueueRequest{QueueType: persistence.QueueTypeHistoryNormal, QueueName: "concurrent"})
	require.NoError(t, err)
	const total = 20
	type result struct {
		id  int64
		err error
	}
	results := make(chan result, total)
	var wg sync.WaitGroup
	for range total {
		wg.Go(func() {
			resp, err := queue.EnqueueMessage(ctx, &persistence.InternalEnqueueMessageRequest{QueueType: persistence.QueueTypeHistoryNormal, QueueName: "concurrent", Blob: &commonpb.DataBlob{Data: []byte("task"), EncodingType: enumspb.ENCODING_TYPE_PROTO3}})
			if err != nil {
				results <- result{err: err}
				return
			}
			results <- result{id: resp.Metadata.ID}
		})
	}
	wg.Wait()
	close(results)
	ids := make(map[int64]bool)
	for result := range results {
		require.NoError(t, result.err)
		ids[result.id] = true
	}
	require.Len(t, ids, total)
	for id := range int64(total) {
		require.True(t, ids[id])
	}
	page, err := queue.ReadMessages(ctx, &persistence.InternalReadMessagesRequest{QueueType: persistence.QueueTypeHistoryNormal, QueueName: "concurrent", PageSize: total})
	require.NoError(t, err)
	require.Len(t, page.Messages, total)
	for i, message := range page.Messages {
		require.Equal(t, int64(i), message.MetaData.ID)
	}
	err = db.Collection("queue_v2_messages").Indexes().DropOne(ctx, "queue_v2_message_order")
	require.NoError(t, err)
	_, err = factory.NewQueueV2()
	require.ErrorContains(t, err, "queue_v2_message_order")
}
