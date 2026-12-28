// temporal-server runs Temporal with the MongoDB custom persistence factory.
package main

import (
	"flag"
	"fmt"
	"os"
	"strings"
	_ "time/tzdata"

	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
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
	flags := flag.NewFlagSet("temporal-server", flag.ContinueOnError)
	configFile := flags.String("config-file", "", "Temporal configuration file")
	services := flags.String("services", strings.Join(temporal.DefaultServices, ","), "comma-separated Temporal services")
	if err := flags.Parse(os.Args[1:]); err != nil {
		return err
	}
	if *configFile == "" || flags.NArg() != 0 {
		return fmt.Errorf("-config-file is required and positional arguments are not supported")
	}
	cfg, err := config.Load(config.WithConfigFile(*configFile))
	if err != nil {
		return fmt.Errorf("load Temporal configuration: %w", err)
	}
	logger := log.NewZapLogger(log.BuildZapLogger(cfg.Log))
	authorizer, err := authorization.GetAuthorizerFromConfig(&cfg.Global.Authorization)
	if err != nil {
		return fmt.Errorf("configure authorizer: %w", err)
	}
	claims, err := authorization.GetClaimMapperFromConfig(&cfg.Global.Authorization, logger)
	if err != nil {
		return fmt.Errorf("configure claim mapper: %w", err)
	}
	audience, err := authorization.GetAudienceMapperFromConfig(&cfg.Global.Authorization)
	if err != nil {
		return fmt.Errorf("configure audience mapper: %w", err)
	}
	names := strings.Split(*services, ",")
	for i := range names {
		names[i] = strings.TrimSpace(names[i])
		if names[i] == "" {
			return fmt.Errorf("service names must not be empty")
		}
	}
	factory := &mongodb.Factory{}
	server, err := temporal.NewServer(temporal.WithConfig(cfg), temporal.WithLogger(logger), temporal.ForServices(names), temporal.WithCustomDataStoreFactory(factory), temporal.WithCustomVisibilityStoreFactory(factory), temporal.WithAuthorizer(authorizer), temporal.WithClaimMapper(func(*config.Config) authorization.ClaimMapper { return claims }), temporal.WithAudienceGetter(func(*config.Config) authorization.JWTAudienceMapper { return audience }), temporal.InterruptOn(temporal.InterruptCh()))
	if err != nil {
		return fmt.Errorf("create Temporal server: %w", err)
	}
	return server.Start()
}
