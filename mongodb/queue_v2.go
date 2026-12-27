package mongodb

import (
	"context"
	"errors"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
)

type (
	queueV2  struct{ queues, messages *mongo.Collection }
	queueKey struct {
		Type persistence.QueueV2Type `bson:"type"`
		Name string                  `bson:"name"`
	}
)

type queueMessageKey struct {
	Type persistence.QueueV2Type `bson:"type"`
	Name string                  `bson:"name"`
	ID   int64                   `bson:"id"`
}
type queueDocument struct {
	ID       queueKey `bson:"_id"`
	MinID    int64    `bson:"min_id"`
	LastID   int64    `bson:"last_id"`
	Revision int64    `bson:"revision"`
}

var _ persistence.QueueV2 = (*queueV2)(nil)

func (q *queueV2) CreateQueue(ctx context.Context, req *persistence.InternalCreateQueueRequest) (*persistence.InternalCreateQueueResponse, error) {
	key := queueKey{Type: req.QueueType, Name: req.QueueName}
	_, err := q.queues.InsertOne(ctx, queueDocument{ID: key, MinID: persistence.FirstQueueMessageID, LastID: persistence.FirstQueueMessageID - 1})
	if mongo.IsDuplicateKeyError(err) {
		return nil, fmt.Errorf("%w: queue type %v and name %v", persistence.ErrQueueAlreadyExists, req.QueueType, req.QueueName)
	}
	if err != nil {
		return nil, serviceerror.NewUnavailablef("CreateQueue: %v", err)
	}
	return &persistence.InternalCreateQueueResponse{}, nil
}

func (q *queueV2) getQueue(ctx context.Context, key queueKey) (*queueDocument, error) {
	var doc queueDocument
	err := q.queues.FindOne(ctx, bson.D{{Key: "_id", Value: key}}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, persistence.NewQueueNotFoundError(key.Type, key.Name)
	}
	if err != nil {
		return nil, serviceerror.NewUnavailablef("get queue: %v", err)
	}
	return &doc, nil
}

func (q *queueV2) EnqueueMessage(ctx context.Context, req *persistence.InternalEnqueueMessageRequest) (*persistence.InternalEnqueueMessageResponse, error) {
	key := queueKey{Type: req.QueueType, Name: req.QueueName}
	if _, err := q.getQueue(ctx, key); err != nil {
		return nil, err
	}
	if req.Blob == nil {
		return nil, serviceerror.NewInvalidArgument("queue message is required")
	}
	session, err := q.queues.Database().Client().StartSession()
	if err != nil {
		return nil, serviceerror.NewUnavailablef("EnqueueMessage: %v", err)
	}
	defer session.EndSession(ctx)
	var messageID int64
	txOptions := options.Transaction().SetReadConcern(readconcern.Snapshot()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	_, err = session.WithTransaction(ctx, func(tx context.Context) (any, error) {
		var doc queueDocument
		err := q.queues.FindOneAndUpdate(tx, bson.D{{Key: "_id", Value: key}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "last_id", Value: int64(1)}}}}, options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&doc)
		if err != nil {
			return nil, err
		}
		messageID = doc.LastID
		id := queueMessageKey{Type: key.Type, Name: key.Name, ID: messageID}
		_, err = q.messages.InsertOne(tx, bson.D{{Key: "_id", Value: id}, {Key: "data", Value: req.Blob.GetData()}, {Key: "encoding", Value: req.Blob.GetEncodingType().String()}})
		return nil, err
	}, txOptions)
	if err != nil {
		return nil, serviceerror.NewUnavailablef("EnqueueMessage: %v", err)
	}
	return &persistence.InternalEnqueueMessageResponse{Metadata: persistence.MessageMetadata{ID: messageID}}, nil
}

func (q *queueV2) ReadMessages(ctx context.Context, req *persistence.InternalReadMessagesRequest) (*persistence.InternalReadMessagesResponse, error) {
	if req.PageSize <= 0 {
		return nil, persistence.ErrNonPositiveReadQueueMessagesPageSize
	}
	key := queueKey{Type: req.QueueType, Name: req.QueueName}
	metadata, err := q.getQueue(ctx, key)
	if err != nil {
		return nil, err
	}
	queue := &persistencespb.Queue{Partitions: map[int32]*persistencespb.QueuePartition{0: {MinMessageId: metadata.MinID}}}
	minID, err := persistence.GetMinMessageIDToReadForQueueV2(key.Type, key.Name, req.NextPageToken, queue)
	if err != nil {
		return nil, err
	}
	filter := bson.D{{Key: "_id.type", Value: key.Type}, {Key: "_id.name", Value: key.Name}, {Key: "_id.id", Value: bson.D{{Key: "$gte", Value: minID}}}}
	cursor, err := q.messages.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id.id", Value: 1}}).SetLimit(int64(req.PageSize)))
	if err != nil {
		return nil, serviceerror.NewUnavailablef("ReadMessages: %v", err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	resp := &persistence.InternalReadMessagesResponse{}
	for cursor.Next(ctx) {
		var doc struct {
			ID       queueMessageKey `bson:"_id"`
			Data     []byte          `bson:"data"`
			Encoding string          `bson:"encoding"`
		}
		if err := cursor.Decode(&doc); err != nil {
			return nil, serviceerror.NewUnavailablef("ReadMessages: %v", err)
		}
		encoding, err := enumspb.EncodingTypeFromString(doc.Encoding)
		if err != nil {
			return nil, serialization.NewUnknownEncodingTypeError(doc.Encoding)
		}
		resp.Messages = append(resp.Messages, persistence.QueueV2Message{MetaData: persistence.MessageMetadata{ID: doc.ID.ID}, Data: &commonpb.DataBlob{Data: doc.Data, EncodingType: encoding}})
	}
	if err := cursor.Err(); err != nil {
		return nil, serviceerror.NewUnavailablef("ReadMessages: %v", err)
	}
	resp.NextPageToken = persistence.GetNextPageTokenForReadMessages(resp.Messages)
	return resp, nil
}

func (q *queueV2) RangeDeleteMessages(ctx context.Context, req *persistence.InternalRangeDeleteMessagesRequest) (*persistence.InternalRangeDeleteMessagesResponse, error) {
	if req.InclusiveMaxMessageMetadata.ID < persistence.FirstQueueMessageID {
		return nil, fmt.Errorf("%w: id is %d but must be >= %d", persistence.ErrInvalidQueueRangeDeleteMaxMessageID, req.InclusiveMaxMessageMetadata.ID, persistence.FirstQueueMessageID)
	}
	key := queueKey{Type: req.QueueType, Name: req.QueueName}
	session, err := q.queues.Database().Client().StartSession()
	if err != nil {
		return nil, serviceerror.NewUnavailablef("RangeDeleteMessages: %v", err)
	}
	defer session.EndSession(ctx)
	var deleted int64
	txOptions := options.Transaction().SetReadConcern(readconcern.Snapshot()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	_, err = session.WithTransaction(ctx, func(tx context.Context) (any, error) {
		var doc queueDocument
		err := q.queues.FindOneAndUpdate(tx, bson.D{{Key: "_id", Value: key}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "revision", Value: int64(1)}}}}, options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&doc)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, persistence.NewQueueNotFoundError(key.Type, key.Name)
		}
		if err != nil {
			return nil, err
		}
		deleted = 0
		if doc.LastID < persistence.FirstQueueMessageID {
			return nil, nil
		}
		r, ok := persistence.GetDeleteRange(persistence.DeleteRequest{LastIDToDeleteInclusive: req.InclusiveMaxMessageMetadata.ID, ExistingMessageRange: persistence.InclusiveMessageRange{MinMessageID: doc.MinID, MaxMessageID: doc.LastID}})
		if !ok {
			return nil, nil
		}
		filter := bson.D{{Key: "_id.type", Value: key.Type}, {Key: "_id.name", Value: key.Name}, {Key: "_id.id", Value: bson.D{{Key: "$gte", Value: r.MinMessageID}, {Key: "$lte", Value: r.MaxMessageID}}}}
		if _, err := q.messages.DeleteMany(tx, filter); err != nil {
			return nil, err
		}
		if _, err := q.queues.UpdateOne(tx, bson.D{{Key: "_id", Value: key}}, bson.D{{Key: "$set", Value: bson.D{{Key: "min_id", Value: r.NewMinMessageID}}}}); err != nil {
			return nil, err
		}
		deleted = r.MessagesToDelete
		return nil, nil
	}, txOptions)
	if err != nil {
		if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
			return nil, err
		}
		return nil, serviceerror.NewUnavailablef("RangeDeleteMessages: %v", err)
	}
	return &persistence.InternalRangeDeleteMessagesResponse{MessagesDeleted: deleted}, nil
}

func (q *queueV2) ListQueues(ctx context.Context, req *persistence.InternalListQueuesRequest) (*persistence.InternalListQueuesResponse, error) {
	if req.PageSize <= 0 {
		return nil, persistence.ErrNonPositiveListQueuesPageSize
	}
	offset, err := persistence.GetOffsetForListQueues(req.NextPageToken)
	if err != nil {
		return nil, err
	}
	if offset < 0 {
		return nil, persistence.ErrNegativeListQueuesOffset
	}
	cursor, err := q.queues.Find(ctx, bson.D{{Key: "_id.type", Value: req.QueueType}}, options.Find().SetSort(bson.D{{Key: "_id.name", Value: 1}}).SetSkip(offset).SetLimit(int64(req.PageSize)))
	if err != nil {
		return nil, serviceerror.NewUnavailablef("ListQueues: %v", err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	resp := &persistence.InternalListQueuesResponse{}
	for cursor.Next(ctx) {
		var doc queueDocument
		if err := cursor.Decode(&doc); err != nil {
			return nil, serviceerror.NewUnavailablef("ListQueues: %v", err)
		}
		count := int64(0)
		if doc.LastID >= persistence.FirstQueueMessageID {
			count = doc.LastID - doc.MinID + 1
		}
		resp.Queues = append(resp.Queues, persistence.QueueInfo{QueueName: doc.ID.Name, MessageCount: count, LastMessageID: doc.LastID})
	}
	if err := cursor.Err(); err != nil {
		return nil, serviceerror.NewUnavailablef("ListQueues: %v", err)
	}
	if len(resp.Queues) > 0 {
		resp.NextPageToken = persistence.GetNextPageTokenForListQueues(offset + int64(len(resp.Queues)))
	}
	return resp, nil
}
