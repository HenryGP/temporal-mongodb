// Package mongodb provides the Temporal persistence factory for MongoDB.
package mongodb

import (
	"errors"
	"fmt"
	"strings"

	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/client"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/resolver"
)

// Factory constructs MongoDB persistence stores for Temporal.
type Factory struct{}

var (
	_ client.AbstractDataStoreFactory = (*Factory)(nil)
	_ persistence.DataStoreFactory    = (*storeFactory)(nil)
)

// NewFactory validates configuration and returns a factory for Temporal stores.
func (*Factory) NewFactory(
	cfg config.CustomDatastoreConfig,
	_ resolver.ServiceResolver,
	_ string,
	_ log.Logger,
	_ metrics.Handler,
	_ serialization.Serializer,
) persistence.DataStoreFactory {
	return &storeFactory{err: validateConfig(cfg)}
}

type storeFactory struct{ err error }

func validateConfig(cfg config.CustomDatastoreConfig) error {
	if cfg.Name != "mongodb" {
		return errors.New("custom datastore name must be mongodb")
	}
	if strings.TrimSpace(cfg.IndexName) == "" {
		return errors.New("mongodb indexName must not be empty")
	}
	uri, ok := cfg.Options["uri"].(string)
	if !ok || uri == "" {
		return errors.New("mongodb uri must be a non-empty string")
	}
	if !strings.HasPrefix(uri, "mongodb://") && !strings.HasPrefix(uri, "mongodb+srv://") {
		return errors.New("mongodb uri must start with mongodb:// or mongodb+srv://")
	}
	return nil
}

func (f *storeFactory) unavailable(store string) error {
	if f.err != nil {
		return fmt.Errorf("invalid mongodb configuration: %w", f.err)
	}
	return fmt.Errorf("mongodb %s is not implemented", store)
}

func (*storeFactory) Close() {}

func (f *storeFactory) NewTaskStore() (persistence.TaskStore, error) {
	return nil, f.unavailable("task store")
}

func (f *storeFactory) NewFairTaskStore() (persistence.TaskStore, error) {
	return nil, f.unavailable("fair task store")
}

func (f *storeFactory) NewShardStore() (persistence.ShardStore, error) {
	return nil, f.unavailable("shard store")
}

func (f *storeFactory) NewMetadataStore() (persistence.MetadataStore, error) {
	return nil, f.unavailable("metadata store")
}

func (f *storeFactory) NewExecutionStore() (persistence.ExecutionStore, error) {
	return nil, f.unavailable("execution store")
}

func (f *storeFactory) NewQueue(persistence.QueueType) (persistence.Queue, error) {
	return nil, f.unavailable("queue")
}

func (f *storeFactory) NewQueueV2() (persistence.QueueV2, error) {
	return nil, f.unavailable("queue v2")
}

func (f *storeFactory) NewClusterMetadataStore() (persistence.ClusterMetadataStore, error) {
	return nil, f.unavailable("cluster metadata store")
}

func (f *storeFactory) NewNexusEndpointStore() (persistence.NexusEndpointStore, error) {
	return nil, f.unavailable("nexus endpoint store")
}
