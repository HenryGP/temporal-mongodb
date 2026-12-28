package mongodb

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

func verifyQueueV2Schema(ctx context.Context, database *mongo.Database) error {
	if err := verifyNamespaceSchema(ctx, database); err != nil {
		return err
	}
	for _, spec := range []struct {
		collection, name string
		keys             bson.D
	}{
		{"queues_v2", "queue_v2_order", bson.D{{Key: "_id.type", Value: int32(1)}, {Key: "_id.name", Value: int32(1)}}},
		{"queue_v2_messages", "queue_v2_message_order", bson.D{{Key: "_id.type", Value: int32(1)}, {Key: "_id.name", Value: int32(1)}, {Key: "_id.id", Value: int32(1)}}},
	} {
		cursor, err := database.Collection(spec.collection).Indexes().List(ctx)
		if err != nil {
			return fmt.Errorf("list %s indexes: %w", spec.collection, err)
		}
		found := false
		for cursor.Next(ctx) {
			var idx struct {
				Name      string   `bson:"name"`
				Keys      bson.D   `bson:"key"`
				Sparse    bool     `bson:"sparse"`
				Partial   bson.Raw `bson:"partialFilterExpression"`
				Collation bson.Raw `bson:"collation"`
			}
			if err := cursor.Decode(&idx); err != nil {
				_ = cursor.Close(ctx)
				return fmt.Errorf("decode %s index: %w", spec.collection, err)
			}
			if idx.Name == spec.name && reflect.DeepEqual(idx.Keys, spec.keys) && !idx.Sparse && len(idx.Partial) == 0 && len(idx.Collation) == 0 {
				found = true
			}
		}
		err = cursor.Err()
		_ = cursor.Close(ctx)
		if err != nil {
			return fmt.Errorf("read %s indexes: %w", spec.collection, err)
		}
		if !found {
			return fmt.Errorf("required index %s is missing or incompatible", spec.name)
		}
	}
	return nil
}

func verifyMatchingSchema(ctx context.Context, database *mongo.Database, fair bool) error {
	if err := verifyNamespaceSchema(ctx, database); err != nil {
		return err
	}
	queueCollection, taskCollection := "matching_queues", "matching_tasks"
	taskKeys := bson.D{{Key: "_id.queue", Value: int32(1)}, {Key: "_id.subqueue", Value: int32(1)}, {Key: "_id.id", Value: int32(1)}}
	taskName := "matching_task_order"
	if fair {
		queueCollection, taskCollection = "fair_matching_queues", "fair_matching_tasks"
		taskName = "fair_matching_task_order"
		taskKeys = bson.D{{Key: "_id.queue", Value: int32(1)}, {Key: "_id.subqueue", Value: int32(1)}, {Key: "_id.pass", Value: int32(1)}, {Key: "_id.id", Value: int32(1)}}
	}
	for _, spec := range []struct {
		collection, name string
		keys             bson.D
	}{
		{queueCollection, "matching_queue_order", bson.D{{Key: "_id.namespace_id", Value: int32(1)}, {Key: "_id.name", Value: int32(1)}, {Key: "_id.type", Value: int32(1)}}},
		{taskCollection, taskName, taskKeys},
		{"matching_user_data", "matching_user_data_order", bson.D{{Key: "_id.namespace_id", Value: int32(1)}, {Key: "_id.queue", Value: int32(1)}}},
		{"matching_user_data", "matching_build_id_lookup", bson.D{{Key: "_id.namespace_id", Value: int32(1)}, {Key: "build_ids", Value: int32(1)}, {Key: "_id.queue", Value: int32(1)}}},
	} {
		cursor, err := database.Collection(spec.collection).Indexes().List(ctx)
		if err != nil {
			return fmt.Errorf("list %s indexes: %w", spec.collection, err)
		}
		found := false
		for cursor.Next(ctx) {
			var idx struct {
				Name      string   `bson:"name"`
				Keys      bson.D   `bson:"key"`
				Sparse    bool     `bson:"sparse"`
				Partial   bson.Raw `bson:"partialFilterExpression"`
				Collation bson.Raw `bson:"collation"`
			}
			if err := cursor.Decode(&idx); err != nil {
				_ = cursor.Close(ctx)
				return err
			}
			if idx.Name == spec.name && reflect.DeepEqual(idx.Keys, spec.keys) && !idx.Sparse && len(idx.Partial) == 0 && len(idx.Collation) == 0 {
				found = true
			}
		}
		err = cursor.Err()
		_ = cursor.Close(ctx)
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("required index %s is missing or incompatible", spec.name)
		}
	}
	return nil
}

func verifyLegacyQueueSchema(ctx context.Context, database *mongo.Database) error {
	if err := verifyNamespaceSchema(ctx, database); err != nil {
		return err
	}
	for _, spec := range []struct {
		collection, name string
		keys             bson.D
	}{
		{"legacy_queue_metadata", "legacy_queue_metadata_version", bson.D{{Key: "version", Value: int32(1)}}},
		{"legacy_queue_messages", "legacy_queue_message_order", bson.D{{Key: "_id.type", Value: int32(1)}, {Key: "_id.id", Value: int32(1)}}},
	} {
		cursor, err := database.Collection(spec.collection).Indexes().List(ctx)
		if err != nil {
			return fmt.Errorf("list %s indexes: %w", spec.collection, err)
		}
		found := false
		for cursor.Next(ctx) {
			var idx struct {
				Name      string   `bson:"name"`
				Keys      bson.D   `bson:"key"`
				Sparse    bool     `bson:"sparse"`
				Partial   bson.Raw `bson:"partialFilterExpression"`
				Collation bson.Raw `bson:"collation"`
			}
			if err := cursor.Decode(&idx); err != nil {
				_ = cursor.Close(ctx)
				return err
			}
			if idx.Name == spec.name && reflect.DeepEqual(idx.Keys, spec.keys) && !idx.Sparse && len(idx.Partial) == 0 && len(idx.Collation) == 0 {
				found = true
			}
		}
		err = cursor.Err()
		_ = cursor.Close(ctx)
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("required index %s is missing or incompatible", spec.name)
		}
	}
	return nil
}

func verifyNamespaceSchema(ctx context.Context, database *mongo.Database) error {
	opts := options.Collection().SetReadConcern(readconcern.Majority()).SetReadPreference(readpref.Primary())
	var hello struct {
		SetName        string `bson:"setName"`
		Message        string `bson:"msg"`
		SessionTimeout *int32 `bson:"logicalSessionTimeoutMinutes"`
	}
	if err := database.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		return fmt.Errorf("inspect mongodb deployment: %w", err)
	}
	if hello.SessionTimeout == nil || (hello.SetName == "" && hello.Message != "isdbgrid") {
		return errors.New("namespace transactions require a MongoDB replica set or sharded cluster with sessions")
	}
	var marker struct {
		Version *int32 `bson:"version"`
	}
	if err := database.Collection("schema_metadata", opts).FindOne(ctx, bson.D{{Key: "_id", Value: "core"}}).Decode(&marker); err != nil {
		return fmt.Errorf("read schema marker: %w", err)
	}
	if marker.Version == nil || *marker.Version != 0 {
		return errors.New("unsupported mongodb schema version: expected 0")
	}
	var counter struct {
		Version *int64 `bson:"notification_version"`
	}
	if err := database.Collection("namespace_metadata", opts).FindOne(ctx, bson.D{{Key: "_id", Value: "global"}}).Decode(&counter); err != nil {
		return fmt.Errorf("read namespace metadata: %w", err)
	}
	if counter.Version == nil || *counter.Version < 1 {
		return errors.New("invalid namespace notification version")
	}
	cursor, err := database.Collection("namespaces", opts).Indexes().List(ctx)
	if err != nil {
		return fmt.Errorf("list namespace indexes: %w", err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	for cursor.Next(ctx) {
		var index struct {
			Name      string   `bson:"name"`
			Key       bson.D   `bson:"key"`
			Unique    bool     `bson:"unique"`
			Sparse    bool     `bson:"sparse"`
			Partial   bson.Raw `bson:"partialFilterExpression"`
			Collation bson.Raw `bson:"collation"`
		}
		if err := cursor.Decode(&index); err != nil {
			return fmt.Errorf("decode namespace index: %w", err)
		}
		if index.Name == "namespace_name_unique" && index.Unique && !index.Sparse && len(index.Partial) == 0 && len(index.Collation) == 0 && len(index.Key) == 1 && index.Key[0].Key == "name" && index.Key[0].Value == int32(1) {
			return nil
		}
	}
	if err := cursor.Err(); err != nil {
		return fmt.Errorf("read namespace indexes: %w", err)
	}
	return errors.New("required unique namespace name index is missing or incompatible")
}

// InitializeSchema verifies the initial marker and prepares namespace metadata.
// Version zero records the scaffold state and does not indicate complete stores.
func InitializeSchema(ctx context.Context, database *mongo.Database) error {
	collection := database.Collection("schema_metadata")
	filter := bson.D{{Key: "_id", Value: "core"}}
	update := bson.D{{Key: "$setOnInsert", Value: bson.D{{Key: "version", Value: int32(0)}}}}
	_, err := collection.UpdateOne(ctx, filter, update, options.UpdateOne().SetUpsert(true))
	if err != nil && !mongo.IsDuplicateKeyError(err) {
		return fmt.Errorf("initialize schema marker: %w", err)
	}
	var marker struct {
		Version *int32 `bson:"version"`
	}
	if err := collection.FindOne(ctx, filter).Decode(&marker); err != nil {
		return fmt.Errorf("read schema marker: %w", err)
	}
	if marker.Version == nil || *marker.Version != 0 {
		return errors.New("unsupported mongodb schema version: expected 0")
	}
	collectionOptions := options.Collection().SetWriteConcern(writeconcern.Majority())
	namespaces := database.Collection("namespaces", collectionOptions)
	_, err = namespaces.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "name", Value: 1}}, Options: options.Index().SetUnique(true).SetName("namespace_name_unique")})
	if err != nil {
		return fmt.Errorf("create namespace name index: %w", err)
	}
	metadata := database.Collection("namespace_metadata", collectionOptions)
	err = metadata.FindOne(ctx, bson.D{{Key: "_id", Value: "global"}}).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		count, countErr := namespaces.CountDocuments(ctx, bson.D{}, options.Count().SetLimit(1))
		if countErr != nil {
			return fmt.Errorf("check existing namespaces: %w", countErr)
		}
		if count > 0 {
			if err := metadata.FindOne(ctx, bson.D{{Key: "_id", Value: "global"}}).Err(); err != nil {
				return errors.New("namespace metadata is missing for existing namespace records")
			}
		}
	} else if err != nil {
		return fmt.Errorf("read namespace metadata: %w", err)
	}
	_, err = metadata.UpdateOne(ctx, bson.D{{Key: "_id", Value: "global"}}, bson.D{{Key: "$setOnInsert", Value: bson.D{{Key: "notification_version", Value: int64(1)}}}}, options.UpdateOne().SetUpsert(true))
	if err != nil && !mongo.IsDuplicateKeyError(err) {
		return fmt.Errorf("initialize namespace metadata: %w", err)
	}
	historyIndex := mongo.IndexModel{Keys: bson.D{{Key: "_id.shard_id", Value: 1}, {Key: "_id.tree_id", Value: 1}, {Key: "_id.branch_id", Value: 1}, {Key: "_id.node_id", Value: 1}, {Key: "_id.transaction_id", Value: -1}}, Options: options.Index().SetName("history_node_order")}
	if _, err := database.Collection("history_nodes", collectionOptions).Indexes().CreateOne(ctx, historyIndex); err != nil {
		return fmt.Errorf("create history node index: %w", err)
	}
	branchIndex := mongo.IndexModel{Keys: bson.D{{Key: "_id.shard_id", Value: 1}, {Key: "_id.tree_id", Value: 1}, {Key: "_id.branch_id", Value: 1}}, Options: options.Index().SetName("history_branch_order")}
	if _, err := database.Collection("history_branches", collectionOptions).Indexes().CreateOne(ctx, branchIndex); err != nil {
		return fmt.Errorf("create history branch index: %w", err)
	}
	taskIndex := mongo.IndexModel{Keys: bson.D{{Key: "_id.shard_id", Value: 1}, {Key: "_id.category_id", Value: 1}, {Key: "_id.fire_time_nanos", Value: 1}, {Key: "_id.task_id", Value: 1}}, Options: options.Index().SetName("history_task_order")}
	if _, err := database.Collection("history_tasks", collectionOptions).Indexes().CreateOne(ctx, taskIndex); err != nil {
		return fmt.Errorf("create history task index: %w", err)
	}
	queueIndex := mongo.IndexModel{Keys: bson.D{{Key: "_id.type", Value: 1}, {Key: "_id.name", Value: 1}}, Options: options.Index().SetName("queue_v2_order")}
	if _, err := database.Collection("queues_v2", collectionOptions).Indexes().CreateOne(ctx, queueIndex); err != nil {
		return fmt.Errorf("create queue index: %w", err)
	}
	messageIndex := mongo.IndexModel{Keys: bson.D{{Key: "_id.type", Value: 1}, {Key: "_id.name", Value: 1}, {Key: "_id.id", Value: 1}}, Options: options.Index().SetName("queue_v2_message_order")}
	if _, err := database.Collection("queue_v2_messages", collectionOptions).Indexes().CreateOne(ctx, messageIndex); err != nil {
		return fmt.Errorf("create queue message index: %w", err)
	}
	for _, spec := range []struct {
		collection string
		name       string
		keys       bson.D
	}{
		{"workflow_executions", "execution_scan_order", bson.D{{Key: "_id.shard_id", Value: 1}, {Key: "_id.namespace_id", Value: 1}, {Key: "_id.workflow_id", Value: 1}, {Key: "_id.run_id", Value: 1}}},
		{"execution_components", "execution_component_order", bson.D{{Key: "_id.execution.shard_id", Value: 1}, {Key: "_id.execution.namespace_id", Value: 1}, {Key: "_id.execution.workflow_id", Value: 1}, {Key: "_id.execution.run_id", Value: 1}, {Key: "_id.kind", Value: 1}, {Key: "_id.id", Value: 1}}},
	} {
		if _, err := database.Collection(spec.collection, collectionOptions).Indexes().CreateOne(ctx, mongo.IndexModel{Keys: spec.keys, Options: options.Index().SetName(spec.name)}); err != nil {
			return fmt.Errorf("create %s index: %w", spec.name, err)
		}
	}
	matchingTasksIndex := mongo.IndexModel{Keys: bson.D{{Key: "_id.queue", Value: 1}, {Key: "_id.subqueue", Value: 1}, {Key: "_id.id", Value: 1}}, Options: options.Index().SetName("matching_task_order")}
	if _, err := database.Collection("matching_tasks", collectionOptions).Indexes().CreateOne(ctx, matchingTasksIndex); err != nil {
		return fmt.Errorf("create matching task index: %w", err)
	}
	for _, index := range []mongo.IndexModel{
		{Keys: bson.D{{Key: "_id.namespace_id", Value: 1}, {Key: "_id.queue", Value: 1}}, Options: options.Index().SetName("matching_user_data_order")},
		{Keys: bson.D{{Key: "_id.namespace_id", Value: 1}, {Key: "build_ids", Value: 1}, {Key: "_id.queue", Value: 1}}, Options: options.Index().SetName("matching_build_id_lookup")},
	} {
		if _, err := database.Collection("matching_user_data", collectionOptions).Indexes().CreateOne(ctx, index); err != nil {
			return fmt.Errorf("create matching user data index: %w", err)
		}
	}
	for _, spec := range []struct {
		collection, name string
		keys             bson.D
	}{
		{"matching_queues", "matching_queue_order", bson.D{{Key: "_id.namespace_id", Value: 1}, {Key: "_id.name", Value: 1}, {Key: "_id.type", Value: 1}}},
		{"fair_matching_queues", "matching_queue_order", bson.D{{Key: "_id.namespace_id", Value: 1}, {Key: "_id.name", Value: 1}, {Key: "_id.type", Value: 1}}},
		{"fair_matching_tasks", "fair_matching_task_order", bson.D{{Key: "_id.queue", Value: 1}, {Key: "_id.subqueue", Value: 1}, {Key: "_id.pass", Value: 1}, {Key: "_id.id", Value: 1}}},
	} {
		if _, err := database.Collection(spec.collection, collectionOptions).Indexes().CreateOne(ctx, mongo.IndexModel{Keys: spec.keys, Options: options.Index().SetName(spec.name)}); err != nil {
			return fmt.Errorf("create %s index: %w", spec.name, err)
		}
	}
	for _, spec := range []struct {
		collection, name string
		keys             bson.D
	}{
		{"legacy_queue_metadata", "legacy_queue_metadata_version", bson.D{{Key: "version", Value: 1}}},
		{"legacy_queue_messages", "legacy_queue_message_order", bson.D{{Key: "_id.type", Value: 1}, {Key: "_id.id", Value: 1}}},
	} {
		if _, err := database.Collection(spec.collection, collectionOptions).Indexes().CreateOne(ctx, mongo.IndexModel{Keys: spec.keys, Options: options.Index().SetName(spec.name)}); err != nil {
			return fmt.Errorf("create %s index: %w", spec.name, err)
		}
	}
	return nil
}
