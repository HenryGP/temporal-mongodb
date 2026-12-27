package mongodb

import (
	"strings"
	"testing"

	"go.temporal.io/server/common/config"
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
			store, err := factory.NewClusterMetadataStore()
			if tc.want == "" {
				if store == nil || err != nil {
					t.Fatalf("got store %v, error %v; want a store without error", store, err)
				}
				return
			}
			if store != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got store %v, error %v; want nil store and error containing %q", store, err, tc.want)
			}
		})
	}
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
