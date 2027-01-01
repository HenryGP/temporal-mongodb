package main

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/temporal"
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

func TestParseServerOptionsUsesChartEnvironment(t *testing.T) {
	env := map[string]string{
		"TEMPORAL_SERVER_CONFIG_FILE_PATH": "/etc/temporal/config.yaml",
		"TEMPORAL_SERVICES":                "history",
		"SERVICES":                         "matching",
	}
	options, err := parseServerOptions(nil, func(key string) (string, bool) {
		value, ok := env[key]
		return value, ok
	})
	require.NoError(t, err)
	require.Equal(t, "/etc/temporal/config.yaml", options.configFile)
	require.Equal(t, []string{"history"}, options.services)
	require.True(t, options.bootstrapDefaultNamespace)
}

func TestParseServerOptionsFallsBackToServicesEnvironment(t *testing.T) {
	env := map[string]string{
		"TEMPORAL_SERVER_CONFIG_FILE_PATH": "/etc/temporal/config.yaml",
		"SERVICES":                         "worker",
	}
	options, err := parseServerOptions(nil, func(key string) (string, bool) {
		value, ok := env[key]
		return value, ok
	})
	require.NoError(t, err)
	require.Equal(t, []string{"worker"}, options.services)
}

func TestParseServerOptionsFlagsOverrideEnvironment(t *testing.T) {
	env := map[string]string{
		"TEMPORAL_SERVER_CONFIG_FILE_PATH":     "/from/env.yaml",
		"TEMPORAL_SERVICES":                    "history",
		"TEMPORAL_BOOTSTRAP_DEFAULT_NAMESPACE": "false",
	}
	options, err := parseServerOptions([]string{
		"-config-file", "/from/flag.yaml",
		"-services", "frontend,matching",
		"-bootstrap-default-namespace=true",
	}, func(key string) (string, bool) {
		value, ok := env[key]
		return value, ok
	})
	require.NoError(t, err)
	require.Equal(t, "/from/flag.yaml", options.configFile)
	require.Equal(t, []string{"frontend", "matching"}, options.services)
	require.True(t, options.bootstrapDefaultNamespace)
}

func TestParseServerOptionsFallbacksAndNamespaceOptOut(t *testing.T) {
	options, err := parseServerOptions([]string{"-config-file", "test.yaml"}, func(string) (string, bool) { return "", false })
	require.NoError(t, err)
	require.Equal(t, "test.yaml", options.configFile)
	require.Equal(t, temporal.DefaultServices, options.services)
	require.True(t, options.bootstrapDefaultNamespace)

	env := map[string]string{
		"TEMPORAL_SERVER_CONFIG_FILE_PATH":     "/etc/temporal/config.yaml",
		"SERVICES":                             "worker",
		"TEMPORAL_BOOTSTRAP_DEFAULT_NAMESPACE": "false",
	}
	options, err = parseServerOptions(nil, func(key string) (string, bool) {
		value, ok := env[key]
		return value, ok
	})
	require.NoError(t, err)
	require.Equal(t, []string{"worker"}, options.services)
	require.False(t, options.bootstrapDefaultNamespace)
}

func TestParseServerOptionsRejectsInvalidBootstrapSetting(t *testing.T) {
	env := map[string]string{
		"TEMPORAL_SERVER_CONFIG_FILE_PATH":     "/etc/temporal/config.yaml",
		"TEMPORAL_BOOTSTRAP_DEFAULT_NAMESPACE": "sometimes",
	}
	_, err := parseServerOptions(nil, func(key string) (string, bool) {
		value, ok := env[key]
		return value, ok
	})
	require.ErrorContains(t, err, "TEMPORAL_BOOTSTRAP_DEFAULT_NAMESPACE")
}

func TestParseServerOptionsFlagOverridesInvalidBootstrapEnvironment(t *testing.T) {
	env := map[string]string{
		"TEMPORAL_SERVER_CONFIG_FILE_PATH":     "/etc/temporal/config.yaml",
		"TEMPORAL_BOOTSTRAP_DEFAULT_NAMESPACE": "sometimes",
	}
	options, err := parseServerOptions([]string{"-bootstrap-default-namespace=false"}, func(key string) (string, bool) {
		value, ok := env[key]
		return value, ok
	})
	require.NoError(t, err)
	require.False(t, options.bootstrapDefaultNamespace)
}
