package mongodb

import (
	"context"
	"os"
	"strings"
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

func TestFactoryConfiguration(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		cfg  config.CustomDatastoreConfig
		want string
	}{
		{"valid", config.CustomDatastoreConfig{Name: "mongodb", IndexName: "temporal", Options: map[string]any{"uri": "mongodb://localhost:27017", "database": "temporal"}}, ""},
		{"wrong name", config.CustomDatastoreConfig{Name: "other"}, "custom datastore name must be mongodb"},
		{"missing index", config.CustomDatastoreConfig{Name: "mongodb"}, "mongodb indexName must not be empty"},
		{"missing uri", config.CustomDatastoreConfig{Name: "mongodb", IndexName: "temporal"}, "mongodb uri must be a non-empty string"},
		{"missing database", config.CustomDatastoreConfig{Name: "mongodb", IndexName: "temporal", Options: map[string]any{"uri": "mongodb://localhost"}}, "mongodb database must be"},
		{"invalid database", config.CustomDatastoreConfig{Name: "mongodb", IndexName: "temporal", Options: map[string]any{"uri": "mongodb://localhost", "database": "bad.name"}}, "mongodb database must be"},
		{"wrong scheme", config.CustomDatastoreConfig{Name: "mongodb", IndexName: "temporal", Options: map[string]any{"uri": "https://example.com", "database": "temporal"}}, "unable to initialize mongodb client"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			factory := (&Factory{}).NewFactory(tc.cfg, nil, "", nil, nil, nil)
			defer factory.Close()
			if tc.want == "" {
				require.NoError(t, factory.(*storeFactory).err)
				return
			}
			store, err := factory.NewClusterMetadataStore()
			if store != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got store %v, error %v; want nil store and error containing %q", store, err, tc.want)
			}
		})
	}
}

func TestNamespaceFactorySchemaReadiness(t *testing.T) {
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
	db := client.Database("temporal_factory_test_" + bson.NewObjectID().Hex())
	defer func() { require.NoError(t, db.Drop(context.Background())) }()
	factory := (&Factory{}).NewFactory(config.CustomDatastoreConfig{Name: "mongodb", IndexName: "test", Options: map[string]any{"uri": uri, "database": db.Name()}}, nil, "test", nil, nil, nil)
	defer factory.Close()
	_, err = factory.NewMetadataStore()
	require.ErrorContains(t, err, "namespace schema is not ready")
	require.NoError(t, InitializeSchema(ctx, db))
	store, err := factory.NewMetadataStore()
	require.NoError(t, err)
	defer store.Close()
	metadata, err := store.GetMetadata(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, metadata.NotificationVersion)
	_, err = store.CreateNamespace(ctx, &persistence.InternalCreateNamespaceRequest{ID: "00000000-0000-0000-0000-000000000001", Name: "factory-test", Namespace: &commonpb.DataBlob{Data: []byte("test"), EncodingType: enumspb.ENCODING_TYPE_PROTO3}})
	require.NoError(t, err)
	namespace, err := store.GetNamespace(ctx, &persistence.GetNamespaceRequest{Name: "factory-test"})
	require.NoError(t, err)
	require.Equal(t, []byte("test"), namespace.Namespace.GetData())
	_, err = db.Collection("namespace_metadata").UpdateOne(ctx, bson.D{{Key: "_id", Value: "global"}}, bson.D{{Key: "$set", Value: bson.D{{Key: "notification_version", Value: 0}}}})
	require.NoError(t, err)
	_, err = factory.NewMetadataStore()
	require.ErrorContains(t, err, "invalid namespace notification version")
	_, err = db.Collection("namespace_metadata").UpdateOne(ctx, bson.D{{Key: "_id", Value: "global"}}, bson.D{{Key: "$set", Value: bson.D{{Key: "notification_version", Value: 1}}}})
	require.NoError(t, err)
	err = db.Collection("namespaces").Indexes().DropOne(ctx, "namespace_name_unique")
	require.NoError(t, err)
	_, err = factory.NewMetadataStore()
	require.ErrorContains(t, err, "unique namespace name index")
	_, err = db.Collection("namespaces").Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "name", Value: 1}}, Options: options.Index().SetName("namespace_name_unique")})
	require.NoError(t, err)
	_, err = factory.NewMetadataStore()
	require.ErrorContains(t, err, "unique namespace name index")
	_, err = db.Collection("schema_metadata").UpdateOne(ctx, bson.D{{Key: "_id", Value: "core"}}, bson.D{{Key: "$set", Value: bson.D{{Key: "version", Value: 2}}}})
	require.NoError(t, err)
	_, err = factory.NewMetadataStore()
	require.ErrorContains(t, err, "unsupported mongodb schema version")
}

func TestFactoryOwnsClient(t *testing.T) {
	t.Parallel()
	cfg := config.CustomDatastoreConfig{
		Name: "mongodb", IndexName: "temporal", Options: map[string]any{
			"uri": "mongodb://localhost:27017", "database": "temporal_test",
		},
	}
	factory := (&Factory{}).NewFactory(cfg, nil, "", nil, nil, nil).(*storeFactory)
	if factory.err != nil || factory.client == nil || factory.database == nil {
		t.Fatalf("factory client initialization failed: %v", factory.err)
	}
	if got := factory.database.Name(); got != "temporal_test" {
		t.Fatalf("database name = %q, want temporal_test", got)
	}
	factory.Close()
	factory.Close()
}

func TestExecutionFactorySchemaReadiness(t *testing.T) {
	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI is not set")
	}
	ctx := t.Context()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	db := client.Database("temporal_execution_factory_" + bson.NewObjectID().Hex())
	t.Cleanup(func() { require.NoError(t, db.Drop(context.Background())) })
	factory := (&Factory{}).NewFactory(config.CustomDatastoreConfig{Name: "mongodb", IndexName: "test", Options: map[string]any{"uri": uri, "database": db.Name()}}, nil, "test", nil, nil, nil)
	t.Cleanup(factory.Close)
	_, err = factory.NewExecutionStore()
	require.ErrorContains(t, err, "execution schema is not ready")
	require.NoError(t, InitializeSchema(ctx, db))
	_, err = factory.NewExecutionStore()
	require.NoError(t, err)
	require.NoError(t, db.Collection("replication_dlq").Indexes().DropOne(ctx, "replication_dlq_order"))
	_, err = factory.NewExecutionStore()
	require.ErrorContains(t, err, "replication_dlq_order")
	require.NoError(t, InitializeSchema(ctx, db))
	_, err = factory.NewExecutionStore()
	require.NoError(t, err)
}
