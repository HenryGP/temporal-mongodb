package main

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/config"
)

func TestDevelopmentConfiguration(t *testing.T) {
	t.Setenv("MONGODB_URI", "mongodb://localhost:27017/?replicaSet=rs0&directConnection=true")
	t.Setenv("POSTGRES_PASSWORD", "test-password")
	cfg, err := config.Load(config.WithConfigFile("../../config/development-mongodb.yaml"))
	require.NoError(t, err)
	require.Equal(t, "mongodb", cfg.Persistence.DefaultStore)
	require.Equal(t, "postgres-visibility", cfg.Persistence.VisibilityStore)
	require.Equal(t, "mongodb", cfg.Persistence.DataStores["mongodb"].CustomDataStoreConfig.Name)
	require.Equal(t, "test-password", cfg.Persistence.DataStores["postgres-visibility"].SQL.Password)
}
