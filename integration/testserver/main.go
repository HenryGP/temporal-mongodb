//go:build test_dep

// testserver is an isolated integration-test server with scoped replication fault hooks.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"go.temporal.io/api/serviceerror"
	replicationspb "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/temporal"

	"github.com/HenryGP/temporal-mongodb/mongodb"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	file := flag.String("config-file", "", "Temporal configuration file")
	flag.Parse()
	if *file == "" {
		return fmt.Errorf("config-file is required")
	}
	cfg, err := config.Load(config.WithConfigFile(*file))
	if err != nil {
		return err
	}
	logger := log.NewZapLogger(log.BuildZapLogger(cfg.Log))
	authorizer, err := authorization.GetAuthorizerFromConfig(&cfg.Global.Authorization)
	if err != nil {
		return err
	}
	claims, err := authorization.GetClaimMapperFromConfig(&cfg.Global.Authorization, logger)
	if err != nil {
		return err
	}
	audience, err := authorization.GetAudienceMapperFromConfig(&cfg.Global.Authorization)
	if err != nil {
		return err
	}
	targetNamespace, targetWorkflow, marker := os.Getenv("TEMPORAL_TEST_DLQ_NAMESPACE"), os.Getenv("TEMPORAL_TEST_DLQ_WORKFLOW"), os.Getenv("TEMPORAL_TEST_DLQ_MARKER")
	if targetNamespace == "" || targetWorkflow == "" || marker == "" {
		return fmt.Errorf("isolated DLQ fault targets and marker are required")
	}
	failing := func() bool { _, err := os.Stat(marker); return err == nil }
	hooks := testhooks.NewTestHooks()
	testhooks.Set(hooks, testhooks.NamespaceReplicationTaskInterceptor, func(_ context.Context, _ *replicationspb.NamespaceTaskAttributes, execute func() error) error {
		if failing() {
			return serviceerror.NewInvalidArgument("injected namespace replication failure")
		}
		return execute()
	}, namespace.Name(targetNamespace))
	testhooks.Set(hooks, testhooks.HistoryReplicationTaskInterceptor, func(task *replicationspb.ReplicationTask, execute func() error) error {
		target := false
		if attr := task.GetHistoryTaskAttributes(); attr != nil && attr.WorkflowId == targetWorkflow {
			target = true
		}
		if attr := task.GetSyncVersionedTransitionTaskAttributes(); attr != nil && attr.WorkflowId == targetWorkflow {
			target = true
		}
		if target && failing() {
			return serviceerror.NewInvalidArgument("injected history replication failure")
		}
		return execute()
	}, testhooks.GlobalScope)
	factory := &mongodb.Factory{}
	server, err := temporal.NewServer(temporal.WithConfig(cfg), temporal.WithLogger(logger), temporal.ForServices(temporal.DefaultServices), temporal.WithCustomDataStoreFactory(factory), temporal.WithCustomVisibilityStoreFactory(factory), temporal.WithAuthorizer(authorizer), temporal.WithClaimMapper(func(*config.Config) authorization.ClaimMapper { return claims }), temporal.WithAudienceGetter(func(*config.Config) authorization.JWTAudienceMapper { return audience }), temporal.WithTestHooks(hooks), temporal.InterruptOn(temporal.InterruptCh()))
	if err != nil {
		return err
	}
	return server.Start()
}
