package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	"github.com/google/uuid"
	hflog "github.com/openshift-hyperfleet/hyperfleet-logger"
	redisclient "github.com/redis/go-redis/v9"
	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/util/wait"
	k8sdiscovery "k8s.io/client-go/discovery"
	discoverycache "k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	coordination "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog/v2"

	"github.com/openshift-hyperfleet/hyperfleet-applier/internal/config"
	"github.com/openshift-hyperfleet/hyperfleet-applier/internal/controllers/applydesire"
	"github.com/openshift-hyperfleet/hyperfleet-applier/internal/controllers/deletedesire"
	"github.com/openshift-hyperfleet/hyperfleet-applier/internal/controllers/readdesire"
	"github.com/openshift-hyperfleet/hyperfleet-applier/internal/controllers/serial"
	"github.com/openshift-hyperfleet/hyperfleet-applier/internal/discovery"
	"github.com/openshift-hyperfleet/hyperfleet-applier/internal/leadership"
	"github.com/openshift-hyperfleet/hyperfleet-applier/internal/reconciler"
	desireclient "github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire/client"
	desireredis "github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire/store/redis"
)

var (
	version string
	commit  string
	date    string
)

func main() {
	if err := newRootCommand().ExecuteContext(context.Background()); err != nil {
		command := strings.Join(os.Args[1:], " ")
		if command == "" {
			command = "(no command)"
		}
		fmt.Fprintf(
			os.Stderr,
			"Error executing command 'applier %s': %s\n",
			config.RedactSecrets(command),
			config.RedactSecrets(err.Error()),
		)
		os.Exit(1)
	}
}

func newRootCommand() *cobra.Command {
	root := &cobra.Command{
		Use:   "applier",
		Short: "HyperFleet Applier - reconcile Kubernetes resource desires",
		Long: `HyperFleet Applier reconciles ApplyDesires, DeleteDesires, and
ReadDesires from a shared store against a Kubernetes management cluster.`,
		SilenceErrors: true,
	}
	root.CompletionOptions.DisableDefaultCmd = true
	root.AddCommand(newServeCommand(), newConfigDumpCommand(), newVersionCommand())
	return root
}

func newServeCommand() *cobra.Command {
	var configFile string
	cmd := &cobra.Command{
		Use:          "serve",
		Short:        "Start the applier reconciliation service",
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := config.LoadConfig(configFile, cmd.Flags())
			if err != nil {
				return err
			}
			if err := initLogging(&cfg.Log); err != nil {
				return fmt.Errorf("initialize logging: %w", err)
			}
			if cfg.DebugConfig {
				data, marshalErr := yaml.Marshal(cfg.Redacted())
				if marshalErr != nil {
					slog.WarnContext(cmd.Context(), "marshal configuration for debug logging", "error", marshalErr)
				} else {
					slog.InfoContext(cmd.Context(), "loaded configuration", "config", string(data))
				}
			}
			return runServe(cmd.Context(), cfg)
		},
	}
	cmd.Flags().StringVarP(&configFile, "config", "c", "", "Path to configuration file (YAML)")
	addConfigOverrideFlags(cmd)
	return cmd
}

func newConfigDumpCommand() *cobra.Command {
	var configFile string
	cmd := &cobra.Command{
		Use:           "config-dump",
		Short:         "Load and print the merged applier configuration as YAML",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := config.LoadConfig(configFile, cmd.Flags())
			if err != nil {
				return err
			}
			data, err := yaml.Marshal(cfg.Redacted())
			if err != nil {
				return fmt.Errorf("marshal configuration: %w", err)
			}
			fmt.Print(string(data))
			return nil
		},
	}
	cmd.Flags().StringVarP(&configFile, "config", "c", "", "Path to configuration file (YAML)")
	addConfigOverrideFlags(cmd)
	return cmd
}

func addConfigOverrideFlags(cmd *cobra.Command) {
	cmd.Flags().Bool("debug-config", false, "Log the merged configuration. Env: HYPERFLEET_DEBUG_CONFIG")
	cmd.Flags().String(
		"management-cluster", "", "Management-cluster partition. Env: HYPERFLEET_MANAGEMENT_CLUSTER",
	)
	cmd.Flags().StringP("log-level", "l", "", "Log level. Env: HYPERFLEET_LOG_LEVEL")
	cmd.Flags().StringP("log-format", "f", "", "Log format. Env: HYPERFLEET_LOG_FORMAT")
	cmd.Flags().String("log-output", "", "Log output. Env: HYPERFLEET_LOG_OUTPUT")
	cmd.Flags().String("redis-url", "", "Redis connection URL. Env: HYPERFLEET_REDIS_URL")
	cmd.Flags().String(
		"kubernetes-kube-config-path", "",
		"Path to kubeconfig; empty uses in-cluster auth. Env: HYPERFLEET_KUBERNETES_KUBE_CONFIG_PATH",
	)
	cmd.Flags().String("poll-interval", "", "Controller poll interval. Env: HYPERFLEET_POLL_INTERVAL")
	cmd.Flags().String(
		"discovery-refresh-interval", "",
		"REST discovery refresh interval. Env: HYPERFLEET_DISCOVERY_REFRESH_INTERVAL",
	)
	cmd.Flags().Bool("desire-store-enabled", false, "Enable Desire Store client. Env: HYPERFLEET_DESIRE_STORE_ENABLED")
	cmd.Flags().String("desire-store-gateway-url", "",
		"Desire Store gateway HTTPS origin. Env: HYPERFLEET_DESIRE_STORE_GATEWAY_URL")
	cmd.Flags().String("desire-store-token-file", "",
		"Projected desire store token file. Env: HYPERFLEET_DESIRE_STORE_TOKEN_FILE")
	cmd.Flags().String("desire-store-ca-bundle-file", "",
		"Desire store gateway CA bundle file. Env: HYPERFLEET_DESIRE_STORE_CA_BUNDLE_FILE")
	cmd.Flags().Int("desire-store-page-size", 0,
		"Desire Store reference list page size; 0 selects the client default (100). "+
			"Env: HYPERFLEET_DESIRE_STORE_PAGE_SIZE")
}

func newVersionCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print version information",
		Run: func(_ *cobra.Command, _ []string) {
			fmt.Printf("Version:    %s\n", version)
			fmt.Printf("Commit:     %s\n", commit)
			fmt.Printf("Build Date: %s\n", date)
		},
	}
}

// initLogging installs the process-wide slog handler from the merged log configuration.
func initLogging(logConfig *config.LogConfig) error {
	level, err := hflog.ParseLevel(logConfig.Level)
	if err != nil {
		return fmt.Errorf("parse log level: %w", err)
	}
	format, err := hflog.ParseFormat(logConfig.Format)
	if err != nil {
		return fmt.Errorf("parse log format: %w", err)
	}
	output, err := hflog.ParseOutput(logConfig.Output)
	if err != nil {
		return fmt.Errorf("parse log output: %w", err)
	}
	handler := hflog.NewHandler(
		"applier",
		version,
		hflog.WithLevel(level),
		hflog.WithFormat(format),
		hflog.WithOutput(output),
	)
	slog.SetDefault(slog.New(handler))
	// Route client-go's klog output (leader election, reflectors) through the
	// same structured pipeline instead of klog's own stderr format, so lease
	// renewal failures surface in the applier's log stream.
	klog.SetLogger(logr.FromSlogHandler(handler))
	return nil
}

// runServe constructs Kubernetes and Redis clients and runs every reconciler until shutdown.
func runServe(parent context.Context, cfg *config.Config) error {
	ctx, stop := signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM)
	defer stop()
	namespace, err := config.ElectionNamespace()
	if err != nil {
		return err
	}
	restConfig, err := clientcmd.BuildConfigFromFlags("", cfg.Clients.Kubernetes.KubeConfigPath)
	if err != nil {
		return fmt.Errorf("build leader election client config: %w", err)
	}
	leaseClient, err := coordination.NewForConfig(restConfig)
	if err != nil {
		return fmt.Errorf("build leader election client: %w", err)
	}

	dyn, mapper, err := newKubernetesClients(restConfig)
	if err != nil {
		return err
	}

	store, closeRedis, err := newRedisStore(ctx, cfg.Clients.Redis.URL)
	if err != nil {
		return err
	}
	defer closeRedis()

	pollInterval := cfg.PollInterval

	reconcilers := []reconciler.Reconcilable{}
	var desireClient *desireclient.Client
	if cfg.Clients.DesireStore.Enabled {
		desireClient, err = desireclient.New(cfg.Clients.DesireStore)
		if err != nil {
			return fmt.Errorf("build desire client: %w", err)
		}
		defer desireClient.Close()

		reconcilers = append(reconcilers,
			applydesire.New(store, store, dyn, mapper, cfg.ManagementCluster, desireClient),
			deletedesire.New(store, store, dyn, mapper, cfg.ManagementCluster, desireClient))
	} else {
		reconcilers = append(reconcilers,
			applydesire.New(store, store, dyn, mapper, cfg.ManagementCluster),
			deletedesire.New(store, store, dyn, mapper, cfg.ManagementCluster))
	}
	readOpts := []readdesire.Option{}
	if desireClient != nil {
		readOpts = append(readOpts, readdesire.WithDesireClient(desireClient))
	}
	readReconciler := readdesire.New(store, store, dyn, mapper, cfg.ManagementCluster, pollInterval, readOpts...)

	createRunnables := []reconciler.Runnable{serial.New(pollInterval, reconcilers...), readReconciler}

	controllers := &partitionControllers{
		interval:      pollInterval,
		syncPartition: newSyncPartition(store, desireClient, cfg.ManagementCluster),
		runnables:     createRunnables,
	}
	leader, err := leadership.New(leaseClient, namespace, cfg.ManagementCluster, uuid.NewString(), controllers)
	if err != nil {
		return err
	}
	runnables := []reconciler.Runnable{discovery.New(mapper, cfg.DiscoveryRefreshInterval), leader}

	slog.InfoContext(ctx,
		"starting HyperFleet Applier",
		"version", version,
		"commit", commit,
		"management_cluster", cfg.ManagementCluster,
	)
	err = startRunnables(ctx, runnables)
	if err == nil {
		slog.Info("HyperFleet Applier stopped gracefully")
	}
	return err
}

// partitionControllers is started by the Lease leader. Both the serial and
// informer loops must wait for the same complete initial partition read.
type partitionControllers struct {
	syncPartition func(context.Context) error
	runnables     []reconciler.Runnable
	interval      time.Duration
}

// newSyncPartition builds the pre-start partition gate: a complete Redis
// store scan, then (when the desire store gateway is enabled) a warm of the
// client's reference-cache views for all three desire types (ADR-0028), so
// the initial reconcile passes list from settled state.
func newSyncPartition(
	store *desireredis.Store, client *desireclient.Client, managementCluster string,
) func(context.Context) error {
	return func(ctx context.Context) error {
		if err := store.SyncPartition(ctx, managementCluster); err != nil {
			return err
		}
		if client != nil {
			return client.SyncPartition(ctx)
		}
		return nil
	}
}

func (p *partitionControllers) Start(ctx context.Context) error {
	if ctx.Err() != nil {
		return nil
	}
	err := wait.PollUntilContextCancel(ctx, p.interval, true, func(ctx context.Context) (bool, error) {
		err := p.syncPartition(ctx)
		if err != nil && retryInitialPartitionRead(err) {
			slog.WarnContext(ctx, "initial desire partition read will retry", "error", err)
			return false, nil
		}
		return err == nil, err
	})
	if ctx.Err() != nil {
		return nil
	}
	if err != nil {
		return fmt.Errorf("initial desire partition read: %w", err)
	}
	return startRunnables(ctx, p.runnables)
}

// REST marks an exhausted temporary operation explicitly. Redis can also return
// transport errors or transient server replies after its own retries are spent.
func retryInitialPartitionRead(err error) bool {
	var temporary interface{ Temporary() bool }
	if errors.As(err, &temporary) && temporary.Temporary() {
		return true
	}
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ENETUNREACH) || errors.Is(err, syscall.EHOSTUNREACH) ||
		errors.Is(err, redisclient.ErrPoolTimeout) || redisclient.IsLoadingError(err) || redisclient.IsTryAgainError(err) ||
		redisclient.IsClusterDownError(err) || redisclient.IsMasterDownError(err) || redisclient.IsMaxClientsError(err) ||
		redisclient.IsReadOnlyError(err) || redisclient.IsNoReplicasError(err)
}

func newKubernetesClients(restConfig *rest.Config) (dynamic.Interface, meta.ResettableRESTMapper, error) {
	dyn, err := dynamic.NewForConfig(restConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("build Kubernetes dynamic client: %w", err)
	}
	discoveryClient, err := k8sdiscovery.NewDiscoveryClientForConfig(restConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("build Kubernetes discovery client: %w", err)
	}
	mapper := restmapper.NewDeferredDiscoveryRESTMapper(discoverycache.NewMemCacheClient(discoveryClient))
	return dyn, mapper, nil
}

func newRedisStore(ctx context.Context, redisURL string) (*desireredis.Store, func(), error) {
	redisOptions, err := redisclient.ParseURL(redisURL)
	if err != nil {
		return nil, nil, fmt.Errorf("parse Redis URL: %w", err)
	}
	redisClient := redisclient.NewClient(redisOptions)
	cleanup := func() {
		if closeErr := redisClient.Close(); closeErr != nil {
			slog.Error("close Redis client", "error", closeErr)
		}
	}
	if pingErr := redisClient.Ping(ctx).Err(); pingErr != nil {
		cleanup()
		return nil, nil, fmt.Errorf("connect to Redis: %w", pingErr)
	}
	return desireredis.New(redisClient), cleanup, nil
}

// startRunnables starts every controller concurrently and waits for all of
// them to stop. Any runnable exit cancels its siblings so the parent wait
// unblocks; a non-nil return is forwarded. A caller-driven cancellation
// remains a clean shutdown.
func startRunnables(ctx context.Context, runnables []reconciler.Runnable) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	errCh := make(chan error, len(runnables))
	var wg sync.WaitGroup
	for _, runnable := range runnables {
		wg.Go(func() {
			err := runnable.Start(runCtx)
			if err != nil {
				slog.Error("runnable stopped", "error", err)
				errCh <- err
			} else {
				slog.Info("runnable stopped")
			}
			cancel()
		})
	}

	<-runCtx.Done()
	wg.Wait()
	close(errCh)

	var errs []error
	for err := range errCh {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
