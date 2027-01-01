// temporal-server runs Temporal with the MongoDB custom persistence factory.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/temporal"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/HenryGP/temporal-mongodb/mongodb"
)

const (
	defaultNamespaceName       = "default"
	systemNamespaceName        = "temporal-system"
	defaultNamespaceRetention  = 72 * time.Hour
	namespaceBootstrapTimeout  = 60 * time.Second
	namespaceBootstrapRetryGap = 500 * time.Millisecond
)

type namespaceBootstrapClient interface {
	ListNamespaces(context.Context, *workflowservice.ListNamespacesRequest, ...grpc.CallOption) (*workflowservice.ListNamespacesResponse, error)
	RegisterNamespace(context.Context, *workflowservice.RegisterNamespaceRequest, ...grpc.CallOption) (*workflowservice.RegisterNamespaceResponse, error)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	options, err := parseServerOptions(os.Args[1:], os.LookupEnv)
	if err != nil {
		return err
	}
	cfg, err := config.Load(config.WithConfigFile(options.configFile))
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
	names := options.services
	factory := &mongodb.Factory{}
	server, err := temporal.NewServer(temporal.WithConfig(cfg), temporal.WithLogger(logger), temporal.ForServices(names), temporal.WithCustomDataStoreFactory(factory), temporal.WithCustomVisibilityStoreFactory(factory), temporal.WithAuthorizer(authorizer), temporal.WithClaimMapper(func(*config.Config) authorization.ClaimMapper { return claims }), temporal.WithAudienceGetter(func(*config.Config) authorization.JWTAudienceMapper { return audience }), temporal.InterruptOn(temporal.InterruptCh()))
	if err != nil {
		return fmt.Errorf("create Temporal server: %w", err)
	}
	if !options.bootstrapDefaultNamespace || !includesService(names, "frontend") {
		return server.Start()
	}
	_, ok := cfg.Services["frontend"]
	if !ok {
		return fmt.Errorf("frontend service configuration is required for default namespace initialization")
	}

	serverErr := make(chan error, 1)
	go func() {
		serverErr <- server.Start()
	}()

	frontendAddress := net.JoinHostPort("127.0.0.1", strconv.Itoa(cfg.Services["frontend"].RPC.GRPCPort))
	bootstrapCtx, cancel := context.WithTimeout(context.Background(), namespaceBootstrapTimeout)
	defer cancel()
	if err := bootstrapDefaultNamespace(bootstrapCtx, frontendAddress, serverErr); err != nil {
		return fmt.Errorf("initialize default namespace: %w", err)
	}
	return <-serverErr
}

type serverOptions struct {
	configFile                string
	services                  []string
	bootstrapDefaultNamespace bool
}

func parseServerOptions(args []string, lookupEnv func(string) (string, bool)) (serverOptions, error) {
	configDefault, _ := lookupEnv("TEMPORAL_SERVER_CONFIG_FILE_PATH")
	servicesDefault, ok := lookupEnv("TEMPORAL_SERVICES")
	if !ok || strings.TrimSpace(servicesDefault) == "" {
		servicesDefault, ok = lookupEnv("SERVICES")
	}
	if !ok || strings.TrimSpace(servicesDefault) == "" {
		servicesDefault = strings.Join(temporal.DefaultServices, ",")
	}

	flags := flag.NewFlagSet("temporal-server", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	configFile := flags.String("config-file", configDefault, "Temporal configuration file")
	services := flags.String("services", servicesDefault, "comma-separated Temporal services")
	bootstrap := flags.Bool("bootstrap-default-namespace", true, "register the default namespace when no user namespace exists")
	if err := flags.Parse(args); err != nil {
		return serverOptions{}, err
	}
	bootstrapFlagSet := false
	flags.Visit(func(parsedFlag *flag.Flag) {
		if parsedFlag.Name == "bootstrap-default-namespace" {
			bootstrapFlagSet = true
		}
	})
	if !bootstrapFlagSet {
		if value, exists := lookupEnv("TEMPORAL_BOOTSTRAP_DEFAULT_NAMESPACE"); exists {
			parsed, err := strconv.ParseBool(strings.TrimSpace(value))
			if err != nil {
				return serverOptions{}, fmt.Errorf("parse TEMPORAL_BOOTSTRAP_DEFAULT_NAMESPACE: %w", err)
			}
			*bootstrap = parsed
		}
	}
	if *configFile == "" || flags.NArg() != 0 {
		return serverOptions{}, fmt.Errorf("-config-file or TEMPORAL_SERVER_CONFIG_FILE_PATH is required; positional arguments are not supported")
	}

	names := strings.Split(*services, ",")
	for i := range names {
		names[i] = strings.TrimSpace(names[i])
		if names[i] == "" {
			return serverOptions{}, fmt.Errorf("service names must not be empty")
		}
	}
	return serverOptions{configFile: *configFile, services: names, bootstrapDefaultNamespace: *bootstrap}, nil
}

func includesService(names []string, name string) bool {
	for _, candidate := range names {
		if candidate == name {
			return true
		}
	}
	return false
}

func bootstrapDefaultNamespace(ctx context.Context, frontendAddress string, serverErr <-chan error) error {
	conn, err := grpc.NewClient(frontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("connect to frontend at %s: %w", frontendAddress, err)
	}
	defer func() { _ = conn.Close() }()
	return ensureDefaultNamespace(ctx, workflowservice.NewWorkflowServiceClient(conn), serverErr)
}

func ensureDefaultNamespace(ctx context.Context, client namespaceBootstrapClient, serverErr <-chan error) error {
	for {
		userNamespaceExists, err := hasUserNamespace(ctx, client)
		if err != nil {
			if !isRetryableBootstrapError(err) {
				return fmt.Errorf("list namespaces: %w", err)
			}
			if err := waitForBootstrapRetry(ctx, serverErr); err != nil {
				return fmt.Errorf("wait for Temporal frontend: %w", err)
			}
			continue
		}
		if userNamespaceExists {
			return nil
		}

		_, err = client.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
			Namespace:                        defaultNamespaceName,
			WorkflowExecutionRetentionPeriod: durationpb.New(defaultNamespaceRetention),
		})
		if err == nil || status.Code(err) == codes.AlreadyExists {
			return nil
		}
		if !isRetryableBootstrapError(err) {
			return fmt.Errorf("register namespace %q: %w", defaultNamespaceName, err)
		}
		if err := waitForBootstrapRetry(ctx, serverErr); err != nil {
			return fmt.Errorf("register namespace %q: %w", defaultNamespaceName, err)
		}
	}
}

func hasUserNamespace(ctx context.Context, client namespaceBootstrapClient) (bool, error) {
	var pageToken []byte
	for {
		response, err := client.ListNamespaces(ctx, &workflowservice.ListNamespacesRequest{
			PageSize:      1000,
			NextPageToken: pageToken,
		})
		if err != nil {
			return false, err
		}
		for _, namespace := range response.GetNamespaces() {
			if namespace.GetNamespaceInfo().GetName() != systemNamespaceName {
				return true, nil
			}
		}
		pageToken = response.GetNextPageToken()
		if len(pageToken) == 0 {
			return false, nil
		}
	}
}

func isRetryableBootstrapError(err error) bool {
	return status.Code(err) == codes.Unavailable || status.Code(err) == codes.DeadlineExceeded
}

func waitForBootstrapRetry(ctx context.Context, serverErr <-chan error) error {
	timer := time.NewTimer(namespaceBootstrapRetryGap)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	case err := <-serverErr:
		if err != nil {
			return fmt.Errorf("server stopped during startup: %w", err)
		}
		return fmt.Errorf("server stopped before namespace initialization")
	}
}
