package main

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/config"
)

func TestDevelopmentConfiguration(t *testing.T) {
	t.Setenv("MONGODB_URI", "mongodb://localhost:27017/?replicaSet=rs0&directConnection=true")
	t.Setenv("TEMPORAL_FRONTEND_BIND_ON_LOCALHOST", "false")
	t.Setenv("TEMPORAL_FRONTEND_BIND_IP", "0.0.0.0")
	cfg, err := config.Load(config.WithConfigFile("../../config/development-mongodb.yaml"))
	require.NoError(t, err)
	require.Equal(t, "mongodb", cfg.Persistence.DefaultStore)
	require.Equal(t, "mongodb-visibility", cfg.Persistence.VisibilityStore)
	require.Equal(t, "mongodb", cfg.Persistence.DataStores["mongodb"].CustomDataStoreConfig.Name)
	require.Equal(t, "mongodb", cfg.Persistence.DataStores["mongodb-visibility"].CustomDataStoreConfig.Name)
	require.Equal(t, "temporal_visibility", cfg.Persistence.DataStores["mongodb-visibility"].CustomDataStoreConfig.IndexName)
	require.Equal(t, "temporal", cfg.Persistence.DataStores["mongodb-visibility"].CustomDataStoreConfig.Options["database"])
	require.False(t, cfg.Services["frontend"].RPC.BindOnLocalHost)
	require.Equal(t, "0.0.0.0", cfg.Services["frontend"].RPC.BindOnIP)
}
