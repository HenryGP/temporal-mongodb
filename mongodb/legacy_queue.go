package mongodb

import (
	"context"
	"encoding/binary"
	"math"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
)

type legacyQueue struct {
	queueType          persistence.QueueType
	metadata, messages *mongo.Collection
}
type legacyMessageKey struct {
	Type persistence.QueueType `bson:"type"`
	ID   int64                 `bson:"id"`
}
type legacyMessage struct {
	ID       legacyMessageKey `bson:"_id"`
	Data     []byte           `bson:"data"`
	Encoding string           `bson:"encoding"`
}
type legacyMetadata struct {
	Type     persistence.QueueType `bson:"_id"`
	Version  int64                 `bson:"version"`
	LastID   int64                 `bson:"last_id"`
	Data     []byte                `bson:"data"`
	Encoding string                `bson:"encoding"`
}

var _ persistence.Queue = (*legacyQueue)(nil)

func (*legacyQueue) Close() {}

func (q *legacyQueue) Init(ctx context.Context, blob *commonpb.DataBlob) error {
	if blob == nil {
		return serviceerror.NewInvalidArgument("queue metadata is required")
	}
	for _, kind := range []persistence.QueueType{q.queueType, -q.queueType} {
		_, err := q.metadata.UpdateOne(ctx, bson.D{{Key: "_id", Value: kind}}, bson.D{{Key: "$setOnInsert", Value: bson.D{{Key: "version", Value: int64(0)}, {Key: "last_id", Value: persistence.EmptyQueueMessageID}, {Key: "data", Value: blob.GetData()}, {Key: "encoding", Value: blob.GetEncodingType().String()}}}}, options.UpdateOne().SetUpsert(true))
		if err != nil && !mongo.IsDuplicateKeyError(err) {
			return serviceerror.NewUnavailablef("Init queue metadata: %v", err)
		}
	}
	return nil
}

func (q *legacyQueue) enqueue(ctx context.Context, kind persistence.QueueType, blob *commonpb.DataBlob) (int64, error) {
	if blob == nil {
		return persistence.EmptyQueueMessageID, serviceerror.NewInvalidArgument("queue message is required")
	}
	session, err := q.metadata.Database().Client().StartSession()
	if err != nil {
		return persistence.EmptyQueueMessageID, serviceerror.NewUnavailablef("enqueue: %v", err)
	}
	defer session.EndSession(ctx)
	opts := options.Transaction().SetReadConcern(readconcern.Snapshot()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	var id int64
	_, err = session.WithTransaction(ctx, func(tx context.Context) (any, error) {
		var metadata legacyMetadata
		err := q.metadata.FindOneAndUpdate(tx, bson.D{{Key: "_id", Value: kind}, {Key: "last_id", Value: bson.D{{Key: "$lt", Value: int64(math.MaxInt64)}}}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "last_id", Value: int64(1)}}}}, options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&metadata)
		if err != nil {
			return nil, err
		}
		id = metadata.LastID
		_, err = q.messages.InsertOne(tx, legacyMessage{ID: legacyMessageKey{Type: kind, ID: id}, Data: blob.GetData(), Encoding: blob.GetEncodingType().String()})
		return nil, err
	}, opts)
	if err != nil {
		return persistence.EmptyQueueMessageID, serviceerror.NewUnavailablef("enqueue: %v", err)
	}
	return id, nil
}

func (q *legacyQueue) EnqueueMessage(ctx context.Context, blob *commonpb.DataBlob) error {
	_, err := q.enqueue(ctx, q.queueType, blob)
	return err
}

func (q *legacyQueue) EnqueueMessageToDLQ(ctx context.Context, blob *commonpb.DataBlob) (int64, error) {
	return q.enqueue(ctx, -q.queueType, blob)
}

func (q *legacyQueue) read(ctx context.Context, kind persistence.QueueType, minID, maxID int64, limit int) ([]*persistence.QueueMessage, error) {
	if limit <= 0 {
		return nil, serviceerror.NewInvalidArgument("positive page size is required")
	}
	filter := bson.D{{Key: "_id.type", Value: kind}, {Key: "_id.id", Value: bson.D{{Key: "$gt", Value: minID}, {Key: "$lte", Value: maxID}}}}
	cursor, err := q.messages.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id.id", Value: 1}}).SetLimit(int64(limit)))
	if err != nil {
		return nil, serviceerror.NewUnavailablef("read queue messages: %v", err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	var messages []*persistence.QueueMessage
	for cursor.Next(ctx) {
		var doc legacyMessage
		if err := cursor.Decode(&doc); err != nil {
			return nil, serviceerror.NewUnavailablef("read queue messages: %v", err)
		}
		messages = append(messages, &persistence.QueueMessage{QueueType: kind, ID: doc.ID.ID, Data: doc.Data, Encoding: doc.Encoding})
	}
	if err := cursor.Err(); err != nil {
		return nil, serviceerror.NewUnavailablef("read queue messages: %v", err)
	}
	return messages, nil
}

func (q *legacyQueue) ReadMessages(ctx context.Context, lastID int64, pageSize int) ([]*persistence.QueueMessage, error) {
	return q.read(ctx, q.queueType, lastID, math.MaxInt64, pageSize)
}

func (q *legacyQueue) ReadMessagesFromDLQ(ctx context.Context, first, last int64, pageSize int, token []byte) ([]*persistence.QueueMessage, []byte, error) {
	if len(token) > 0 {
		if len(token) != 8 {
			return nil, nil, serviceerror.NewInvalidArgument("invalid queue page token")
		}
		id := int64(binary.LittleEndian.Uint64(token))
		if id < first || id > last {
			return nil, nil, serviceerror.NewInvalidArgument("invalid queue page token")
		}
		first = id
	}
	messages, err := q.read(ctx, -q.queueType, first, last, pageSize)
	if err != nil {
		return nil, nil, err
	}
	var next []byte
	if len(messages) == pageSize {
		next = make([]byte, 8)
		binary.LittleEndian.PutUint64(next, uint64(messages[len(messages)-1].ID))
	}
	return messages, next, nil
}

func (q *legacyQueue) DeleteMessagesBefore(ctx context.Context, id int64) error {
	_, err := q.messages.DeleteMany(ctx, bson.D{{Key: "_id.type", Value: q.queueType}, {Key: "_id.id", Value: bson.D{{Key: "$lt", Value: id}}}})
	if err != nil {
		return serviceerror.NewUnavailablef("DeleteMessagesBefore: %v", err)
	}
	return nil
}

func (q *legacyQueue) DeleteMessageFromDLQ(ctx context.Context, id int64) error {
	_, err := q.messages.DeleteOne(ctx, bson.D{{Key: "_id", Value: legacyMessageKey{Type: -q.queueType, ID: id}}})
	if err != nil {
		return serviceerror.NewUnavailablef("DeleteMessageFromDLQ: %v", err)
	}
	return nil
}

func (q *legacyQueue) RangeDeleteMessagesFromDLQ(ctx context.Context, first, last int64) error {
	_, err := q.messages.DeleteMany(ctx, bson.D{{Key: "_id.type", Value: -q.queueType}, {Key: "_id.id", Value: bson.D{{Key: "$gt", Value: first}, {Key: "$lte", Value: last}}}})
	if err != nil {
		return serviceerror.NewUnavailablef("RangeDeleteMessagesFromDLQ: %v", err)
	}
	return nil
}

func (q *legacyQueue) getAck(ctx context.Context, kind persistence.QueueType) (*persistence.InternalQueueMetadata, error) {
	var doc legacyMetadata
	err := q.metadata.FindOne(ctx, bson.D{{Key: "_id", Value: kind}}).Decode(&doc)
	if err != nil {
		return nil, serviceerror.NewUnavailablef("get queue metadata: %v", err)
	}
	return &persistence.InternalQueueMetadata{Blob: persistence.NewDataBlob(doc.Data, doc.Encoding), Version: doc.Version}, nil
}

func (q *legacyQueue) updateAck(ctx context.Context, kind persistence.QueueType, metadata *persistence.InternalQueueMetadata) error {
	if metadata == nil || metadata.Blob == nil {
		return serviceerror.NewInvalidArgument("queue metadata is required")
	}
	filter := bson.D{{Key: "_id", Value: kind}, {Key: "version", Value: metadata.Version}}
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "data", Value: metadata.Blob.GetData()}, {Key: "encoding", Value: metadata.Blob.GetEncodingType().String()}}}, {Key: "$inc", Value: bson.D{{Key: "version", Value: int64(1)}}}}
	result, err := q.metadata.UpdateOne(ctx, filter, update)
	if err != nil {
		return serviceerror.NewUnavailablef("update queue metadata: %v", err)
	}
	if result.MatchedCount != 1 {
		return &persistence.ConditionFailedError{Msg: "queue metadata version mismatch"}
	}
	return nil
}

func (q *legacyQueue) UpdateAckLevel(ctx context.Context, metadata *persistence.InternalQueueMetadata) error {
	return q.updateAck(ctx, q.queueType, metadata)
}

func (q *legacyQueue) GetAckLevels(ctx context.Context) (*persistence.InternalQueueMetadata, error) {
	return q.getAck(ctx, q.queueType)
}

func (q *legacyQueue) UpdateDLQAckLevel(ctx context.Context, metadata *persistence.InternalQueueMetadata) error {
	return q.updateAck(ctx, -q.queueType, metadata)
}

func (q *legacyQueue) GetDLQAckLevels(ctx context.Context) (*persistence.InternalQueueMetadata, error) {
	return q.getAck(ctx, -q.queueType)
}
