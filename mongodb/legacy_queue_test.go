//go:build integration

package mongodb

import (
	"context"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/persistence"
)

func TestLegacyQueueBoundariesAndReadiness(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_legacy_test_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	factory := (&Factory{}).NewFactory(config.CustomDatastoreConfig{Name: "mongodb", IndexName: "test", Options: map[string]any{"uri": uri, "database": db.Name()}}, nil, "test", nil, nil, nil)
	t.Cleanup(factory.Close)
	_, err = factory.NewQueue(persistence.NamespaceReplicationQueueType)
	require.ErrorContains(t, err, "legacy queue schema is not ready")
	require.NoError(t, InitializeSchema(ctx, db))
	queue, err := factory.NewQueue(persistence.NamespaceReplicationQueueType)
	require.NoError(t, err)
	_, err = factory.NewQueue(0)
	require.Error(t, err)
	other, err := factory.NewQueue(persistence.QueueType(2))
	require.NoError(t, err)
	blob := persistence.NewDataBlob([]byte("data"), "Proto3")
	require.NoError(t, queue.Init(ctx, blob))
	require.NoError(t, other.Init(ctx, blob))
	require.NoError(t, other.EnqueueMessage(ctx, blob))
	require.NoError(t, queue.Init(ctx, persistence.NewDataBlob([]byte("other"), "Proto3")))
	ack, err := queue.GetAckLevels(ctx)
	require.NoError(t, err)
	require.Equal(t, blob, ack.Blob)
	require.EqualValues(t, 0, ack.Version)
	require.NoError(t, queue.UpdateAckLevel(ctx, ack))
	require.ErrorAs(t, queue.UpdateAckLevel(ctx, ack), new(*persistence.ConditionFailedError))
	oversized := persistence.NewDataBlob(make([]byte, 17<<20), "Proto3")
	require.Error(t, queue.EnqueueMessage(ctx, oversized))
	for range 4 {
		require.NoError(t, queue.EnqueueMessage(ctx, blob))
	}
	messages, err := queue.ReadMessages(ctx, -1, 10)
	require.NoError(t, err)
	require.Len(t, messages, 4)
	otherMessages, err := other.ReadMessages(ctx, -1, 10)
	require.NoError(t, err)
	require.Len(t, otherMessages, 1)
	require.EqualValues(t, 0, otherMessages[0].ID)
	for i, msg := range messages {
		require.EqualValues(t, i, msg.ID)
	}
	require.NoError(t, queue.DeleteMessagesBefore(ctx, 2))
	messages, err = queue.ReadMessages(ctx, -1, 10)
	require.NoError(t, err)
	require.Len(t, messages, 2)
	require.EqualValues(t, 2, messages[0].ID)
	for i := range 4 {
		id, err := queue.EnqueueMessageToDLQ(ctx, blob)
		require.NoError(t, err)
		require.EqualValues(t, i, id)
	}
	dlq, token, err := queue.ReadMessagesFromDLQ(ctx, -1, 3, 2, nil)
	require.NoError(t, err)
	require.Len(t, dlq, 2)
	require.NotEmpty(t, token)
	dlq, _, err = queue.ReadMessagesFromDLQ(ctx, -1, 3, 2, token)
	require.NoError(t, err)
	require.Len(t, dlq, 2)
	require.EqualValues(t, 2, dlq[0].ID)
	_, _, err = queue.ReadMessagesFromDLQ(ctx, -1, 3, 2, []byte("invalid"))
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
	require.NoError(t, queue.RangeDeleteMessagesFromDLQ(ctx, 0, 2))
	dlq, _, err = queue.ReadMessagesFromDLQ(ctx, -1, 3, 10, nil)
	require.NoError(t, err)
	require.Len(t, dlq, 2)
	require.EqualValues(t, 0, dlq[0].ID)
	require.EqualValues(t, 3, dlq[1].ID)
	require.NoError(t, queue.DeleteMessageFromDLQ(ctx, 0))
	dlq, _, err = queue.ReadMessagesFromDLQ(ctx, -1, 3, 10, nil)
	require.NoError(t, err)
	require.Len(t, dlq, 1)
	require.EqualValues(t, 3, dlq[0].ID)
	require.NoError(t, queue.RangeDeleteMessagesFromDLQ(ctx, -1, 3))
	nextID, err := queue.EnqueueMessageToDLQ(ctx, blob)
	require.NoError(t, err)
	require.EqualValues(t, 4, nextID)
	require.NoError(t, db.Collection("legacy_queue_messages").Indexes().DropOne(ctx, "legacy_queue_message_order"))
	_, err = factory.NewQueue(persistence.NamespaceReplicationQueueType)
	require.ErrorContains(t, err, "legacy_queue_message_order")
}

func TestLegacyQueueConcurrentAck(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_legacy_ack_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	require.NoError(t, InitializeSchema(ctx, db))
	factory := (&Factory{}).NewFactory(config.CustomDatastoreConfig{Name: "mongodb", IndexName: "test", Options: map[string]any{"uri": uri, "database": db.Name()}}, nil, "test", nil, nil, nil)
	t.Cleanup(factory.Close)
	q, err := factory.NewQueue(persistence.NamespaceReplicationQueueType)
	require.NoError(t, err)
	blob := persistence.NewDataBlob([]byte("data"), "Proto3")
	require.NoError(t, q.Init(ctx, blob))
	ack, err := q.GetAckLevels(ctx)
	require.NoError(t, err)
	results := make(chan error, 2)
	for range 2 {
		go func() { results <- q.UpdateAckLevel(ctx, ack) }()
	}
	success := 0
	for range 2 {
		err := <-results
		if err == nil {
			success++
		} else {
			require.ErrorAs(t, err, new(*persistence.ConditionFailedError))
		}
	}
	require.Equal(t, 1, success)
	got, err := q.GetAckLevels(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, got.Version)
	dlq, err := q.GetDLQAckLevels(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 0, dlq.Version)
}

func TestLegacyQueueUnknownCommitResult(t *testing.T) {
	uri := os.Getenv("MONGODB_FAILPOINT_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_FAILPOINT_TEST_URI requires an isolated mongod with test commands enabled")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var commits atomic.Int32
	monitor := &event.CommandMonitor{Started: func(_ context.Context, e *event.CommandStartedEvent) {
		if e.CommandName == "commitTransaction" {
			commits.Add(1)
		}
	}}
	client, err := mongo.Connect(options.Client().ApplyURI(uri).SetMonitor(monitor))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_legacy_commit_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	require.NoError(t, InitializeSchema(ctx, db))
	q := &legacyQueue{queueType: persistence.NamespaceReplicationQueueType, metadata: db.Collection("legacy_queue_metadata"), messages: db.Collection("legacy_queue_messages")}
	blob := persistence.NewDataBlob([]byte("data"), "Proto3")
	require.NoError(t, q.Init(ctx, blob))
	admin := client.Database("admin")
	err = admin.RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: bson.D{{Key: "times", Value: 1}}}, {Key: "data", Value: bson.D{{Key: "failCommands", Value: bson.A{"commitTransaction"}}, {Key: "errorCode", Value: 91}, {Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}}}}).Err()
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, admin.RunCommand(context.Background(), bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}}).Err())
	})
	require.NoError(t, q.EnqueueMessage(ctx, blob))
	require.GreaterOrEqual(t, commits.Load(), int32(2))
	messages, err := q.ReadMessages(ctx, -1, 10)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	require.EqualValues(t, 0, messages[0].ID)
}
