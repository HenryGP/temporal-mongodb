// Package mongodb provides the Temporal persistence factory for MongoDB.
package mongodb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/client"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/visibility"
	"go.temporal.io/server/common/resolver"
)

// Factory constructs MongoDB persistence stores for Temporal.
type Factory struct{}

var (
	_ client.AbstractDataStoreFactory   = (*Factory)(nil)
	_ persistence.DataStoreFactory      = (*storeFactory)(nil)
	_ visibility.VisibilityStoreFactory = (*Factory)(nil)
)

// NewFactory validates configuration and returns a factory for Temporal stores.
func (*Factory) NewFactory(
	cfg config.CustomDatastoreConfig,
	_ resolver.ServiceResolver,
	clusterName string,
	logger log.Logger,
	_ metrics.Handler,
	serializer serialization.Serializer,
) persistence.DataStoreFactory {
	if serializer == nil {
		serializer = serialization.NewSerializer()
	}
	f := &storeFactory{logger: logger, clusterName: clusterName, serializer: serializer}
	uri, database, err := validateConfig(cfg)
	if err != nil {
		f.err = err
		return f
	}
	mongoClient, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		// Driver errors can contain the connection string and credentials.
		f.err = errors.New("unable to initialize mongodb client; check the connection URI")
		return f
	}
	f.client = mongoClient
	f.database = mongoClient.Database(database)
	return f
}

type storeFactory struct {
	err         error
	client      *mongo.Client
	database    *mongo.Database
	logger      log.Logger
	clusterName string
	serializer  serialization.Serializer
	closeOnce   sync.Once
}

func validateConfig(cfg config.CustomDatastoreConfig) (string, string, error) {
	if cfg.Name != "mongodb" {
		return "", "", errors.New("custom datastore name must be mongodb")
	}
	if strings.TrimSpace(cfg.IndexName) == "" {
		return "", "", errors.New("mongodb indexName must not be empty")
	}
	uri, ok := cfg.Options["uri"].(string)
	if !ok || uri == "" {
		return "", "", errors.New("mongodb uri must be a non-empty string")
	}
	database, ok := cfg.Options["database"].(string)
	if !ok || database == "" || len(database) > 63 || strings.ContainsAny(database, "/\\. \"$\x00") {
		return "", "", errors.New("mongodb database must be a valid non-empty database name")
	}
	return uri, database, nil
}

func (f *storeFactory) unavailable(store string) error {
	if f.err != nil {
		return fmt.Errorf("invalid mongodb configuration: %w", f.err)
	}
	return fmt.Errorf("mongodb %s is not implemented", store)
}

func (f *storeFactory) Close() {
	f.closeOnce.Do(func() {
		if f.client != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := f.client.Disconnect(ctx); err != nil && f.logger != nil {
				f.logger.Warn("Failed to disconnect MongoDB client", tag.Error(err))
			}
		}
	})
}

func (f *storeFactory) NewTaskStore() (persistence.TaskStore, error) {
	return f.newMatchingStore(false)
}

func (f *storeFactory) NewFairTaskStore() (persistence.TaskStore, error) {
	return f.newMatchingStore(true)
}

func (f *storeFactory) newMatchingStore(fair bool) (persistence.TaskStore, error) {
	if f.err != nil {
		return nil, f.unavailable("task store")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := verifyMatchingSchema(ctx, f.database, fair); err != nil {
		return nil, fmt.Errorf("matching schema is not ready: %w", err)
	}
	queueCollection, taskCollection := "matching_queues", "matching_tasks"
	if fair {
		queueCollection, taskCollection = "fair_matching_queues", "fair_matching_tasks"
	}
	opts := options.Collection().SetReadConcern(readconcern.Majority()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	store := &matchingQueueRecords{queues: f.database.Collection(queueCollection, opts), tasks: f.database.Collection(taskCollection, opts), userData: f.database.Collection("matching_user_data", opts)}
	if fair {
		return &fairMatchingRecords{matchingQueueRecords: store}, nil
	}
	return store, nil
}

func (f *storeFactory) NewShardStore() (persistence.ShardStore, error) {
	if f.err != nil {
		return nil, f.unavailable("shard store")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := verifyPersistenceSchema(ctx, f.database); err != nil {
		return nil, fmt.Errorf("shard schema is not ready: %w", err)
	}
	collection := f.database.Collection("shards", options.Collection().SetReadConcern(readconcern.Majority()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority()))
	return &shardStore{collection: collection, clusterName: f.clusterName}, nil
}

func (f *storeFactory) NewMetadataStore() (persistence.MetadataStore, error) {
	if f.err != nil {
		return nil, f.unavailable("metadata store")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := verifyNamespaceSchema(ctx, f.database); err != nil {
		return nil, fmt.Errorf("namespace schema is not ready: %w", err)
	}
	opts := options.Collection().SetReadConcern(readconcern.Majority()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	return &namespaceRecords{collection: f.database.Collection("namespaces", opts), metadata: f.database.Collection("namespace_metadata", opts)}, nil
}

func (f *storeFactory) NewExecutionStore() (persistence.ExecutionStore, error) {
	if f.err != nil {
		return nil, f.unavailable("execution store")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := verifyExecutionSchema(ctx, f.database); err != nil {
		return nil, fmt.Errorf("execution schema is not ready: %w", err)
	}
	opts := options.Collection().SetReadConcern(readconcern.Majority()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	history := &historyRecords{nodes: f.database.Collection("history_nodes", opts), branches: f.database.Collection("history_branches", opts), branchUtil: persistence.NewHistoryBranchUtil(f.serializer)}
	taskRecords := &historyTaskRecords{shards: f.database.Collection("shards", opts), tasks: f.database.Collection("history_tasks", opts)}
	records := &executionRecords{current: f.database.Collection("current_executions", opts), executions: f.database.Collection("workflow_executions", opts), components: f.database.Collection("execution_components", opts), replicationDLQ: f.database.Collection("replication_dlq", opts), history: history, historyTasks: taskRecords}
	return &executionStore{executionRecords: records, historyRecords: history, historyTaskRecords: taskRecords}, nil
}

func (f *storeFactory) NewQueue(queueType persistence.QueueType) (persistence.Queue, error) {
	if f.err != nil {
		return nil, f.unavailable("queue")
	}
	if queueType <= 0 {
		return nil, errors.New("legacy queue type must be positive")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := verifyLegacyQueueSchema(ctx, f.database); err != nil {
		return nil, fmt.Errorf("legacy queue schema is not ready: %w", err)
	}
	opts := options.Collection().SetReadConcern(readconcern.Majority()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	return &legacyQueue{queueType: queueType, metadata: f.database.Collection("legacy_queue_metadata", opts), messages: f.database.Collection("legacy_queue_messages", opts)}, nil
}

func (f *storeFactory) NewQueueV2() (persistence.QueueV2, error) {
	if f.err != nil {
		return nil, f.unavailable("queue v2")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := verifyQueueV2Schema(ctx, f.database); err != nil {
		return nil, fmt.Errorf("queue schema is not ready: %w", err)
	}
	opts := options.Collection().SetReadConcern(readconcern.Majority()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	return &queueV2{queues: f.database.Collection("queues_v2", opts), messages: f.database.Collection("queue_v2_messages", opts)}, nil
}

func (f *storeFactory) NewClusterMetadataStore() (persistence.ClusterMetadataStore, error) {
	if f.err != nil {
		return nil, f.unavailable("cluster metadata store")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := verifyPersistenceSchema(ctx, f.database); err != nil {
		return nil, fmt.Errorf("cluster metadata schema is not ready: %w", err)
	}
	opts := options.Collection().SetReadConcern(readconcern.Majority()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	return &clusterMetadataRecords{collection: f.database.Collection("cluster_metadata", opts), members: f.database.Collection("cluster_members", opts)}, nil
}

func (f *storeFactory) NewNexusEndpointStore() (persistence.NexusEndpointStore, error) {
	if f.err != nil {
		return nil, f.unavailable("nexus endpoint store")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := verifyNamespaceSchema(ctx, f.database); err != nil {
		return nil, fmt.Errorf("nexus schema is not ready: %w", err)
	}
	opts := options.Collection().SetReadConcern(readconcern.Majority()).SetReadPreference(readpref.Primary()).SetWriteConcern(writeconcern.Majority())
	return &nexusStore{endpoints: f.database.Collection("nexus_endpoints", opts), metadata: f.database.Collection("nexus_metadata", opts)}, nil
}
