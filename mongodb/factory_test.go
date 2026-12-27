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
		{"valid", config.CustomDatastoreConfig{Name: "mongodb", IndexName: "temporal", Options: map[string]any{"uri": "mongodb://localhost:27017"}}, "mongodb cluster metadata store is not implemented"},
		{"wrong name", config.CustomDatastoreConfig{Name: "other"}, "custom datastore name must be mongodb"},
		{"missing index", config.CustomDatastoreConfig{Name: "mongodb"}, "mongodb indexName must not be empty"},
		{"missing uri", config.CustomDatastoreConfig{Name: "mongodb", IndexName: "temporal"}, "mongodb uri must be a non-empty string"},
		{"wrong scheme", config.CustomDatastoreConfig{Name: "mongodb", IndexName: "temporal", Options: map[string]any{"uri": "https://example.com"}}, "mongodb uri must start with"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			factory := (&Factory{}).NewFactory(tc.cfg, nil, "", nil, nil, nil)
			defer factory.Close()
			store, err := factory.NewClusterMetadataStore()
			if store != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got store %v, error %v; want nil store and error containing %q", store, err, tc.want)
			}
		})
	}
}
