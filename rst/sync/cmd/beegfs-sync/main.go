package main

import (
	"context"
	"fmt"
	"log"
	"math"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/spf13/pflag"
	"github.com/thinkparq/beegfs-go/common/configmgr"
	"github.com/thinkparq/beegfs-go/common/logger"
	"github.com/thinkparq/beegfs-go/common/registry"
	"github.com/thinkparq/beegfs-go/common/telemetry"
	ctl "github.com/thinkparq/beegfs-go/ctl/pkg/config"
	"github.com/thinkparq/beegfs-go/ctl/pkg/ctl/procfs"
	"github.com/thinkparq/beegfs-go/rst/internal/connauth"
	"github.com/thinkparq/beegfs-go/rst/sync/internal/beeremote"
	"github.com/thinkparq/beegfs-go/rst/sync/internal/config"
	"github.com/thinkparq/beegfs-go/rst/sync/internal/server"
	"github.com/thinkparq/beegfs-go/rst/sync/internal/workmgr"
	"github.com/thinkparq/protobuf/go/flex"
	"go.uber.org/zap"
)

const (
	envVarPrefix = "BEESYNC_"
)

// Set by the build process using ldflags.
var (
	binaryName = "unknown"
	version    = "unknown"
	commit     = "unknown"
	buildTime  = "unknown"
)

var capabilities = map[string]*flex.Feature{
	registry.FeatureFilterFiles:              nil,
	registry.FeatureRestorePolicyAndCooldown: nil,
	registry.FeatureSyncDrain:                nil,
	registry.FeatureRemoteLockRelease:        nil,
	registry.FeatureReserveBeforeLock:        nil,
	registry.FeatureConnAuth:                 nil,
}

func main() {
	pflag.Bool("version", false, "Print the version then exit.")
	pflag.String("cfg-file", "", "The path to the a configuration file (can be omitted to set all configuration using flags and/or environment variables).")
	pflag.String("mount-point", "", "The path where BeeGFS is mounted.")
	pflag.String("auth.auth-file", "", "Read the connection authentication secret from this file instead of the file the BeeGFS client of mount-point reports. Only needed when the client's settings or its auth file cannot be read, such as in a container.")
	pflag.Bool("auth.auth-disable", false, "Run without connection authentication when the settings of the BeeGFS client of mount-point cannot be read. Only for file systems that do not use connection authentication.")
	pflag.String("service-name", "beegfs-sync", "Service name used in telemetry resource attributes.")
	pflag.String("log.type", "stderr", "Where log messages should be sent ('stderr', 'stdout', 'syslog', 'logfile').")
	pflag.String("log.file", "/var/log/beegfs/beegfs-sync.log", "The path to the desired log file when logType is 'log.file' (if needed the directory and all parent directories will be created).")
	pflag.Int8("log.level", 3, "Adjust the logging level (0=Fatal, 1=Error, 2=Warn, 3=Info, 4+5=Debug).")
	pflag.Int("log.max-size", 1000, "When log.type is 'logfile' the maximum size of the log.file in megabytes before it is rotated.")
	pflag.Int("log.num-rotated-files", 5, "When log.type is 'logfile' the maximum number old log.file(s) to keep when log.max-size is reached and the log is rotated.")
	pflag.Bool("log.developer", false, "Enable developer logging including stack traces and setting the equivalent of log.level=5 and log.type=stdout (all other log settings are ignored).")
	pflag.Bool("telemetry.otlp.enabled", false, "Enable pushing metrics via OTLP.")
	pflag.String("telemetry.otlp.protocol", "grpc", "OTLP transport ('grpc' or 'http').")
	pflag.String("telemetry.otlp.endpoint", "localhost:4317", "OTLP collector endpoint.")
	pflag.Duration("telemetry.otlp.interval", 30*time.Second, "OTLP export interval.")
	pflag.String("telemetry.otlp.url-path", "", "OTLP HTTP URL path. HTTP only; Grafana Mimir uses '/otlp/v1/metrics'.")
	pflag.String("telemetry.otlp.compression", "gzip", "OTLP export compression ('gzip' or 'none').")
	pflag.Duration("telemetry.otlp.timeout", 10*time.Second, "OTLP export timeout.")
	pflag.String("telemetry.otlp.tls-cert-file", "", "Use the specified certificate to verify and encrypt OTLP traffic. Leave empty to only use the system's default certificate pool.")
	pflag.Bool("telemetry.otlp.tls-disable-verification", false, "Disable TLS server verification for OTLP connections.")
	pflag.Bool("telemetry.otlp.tls-disable", false, "Disable TLS entirely for OTLP connections.")
	pflag.Bool("telemetry.logs.enabled", false, "Enable exporting logs via OTLP.")
	pflag.String("telemetry.logs.protocol", "grpc", "OTLP logs transport ('grpc' or 'http').")
	pflag.String("telemetry.logs.endpoint", "localhost:4317", "OTLP logs collector endpoint.")
	pflag.String("telemetry.logs.url-path", "", "OTLP logs HTTP URL path. HTTP only; Grafana Loki uses '/otlp/v1/logs'.")
	pflag.String("telemetry.logs.compression", "gzip", "OTLP logs export compression ('gzip' or 'none').")
	pflag.Duration("telemetry.logs.timeout", 10*time.Second, "OTLP logs export timeout.")
	pflag.String("telemetry.logs.tls-cert-file", "", "Use the specified certificate to verify and encrypt OTLP log traffic. Leave empty to only use the system's default certificate pool.")
	pflag.Bool("telemetry.logs.tls-disable-verification", false, "Disable TLS server verification for OTLP log connections.")
	pflag.Bool("telemetry.logs.tls-disable", false, "Disable TLS entirely for OTLP log connections.")
	pflag.String("server.address", "127.0.0.1:9011", "The hostname:port where this Sync node should listen for work requests.")
	pflag.String("server.tls-cert-file", "/etc/beegfs/cert.pem", "Path to a certificate file that provides the identify of this Sync node's gRPC server.")
	pflag.String("server.tls-key-file", "/etc/beegfs/key.pem", "Path to the key file belonging to the certificate for this Sync node's gRPC server.")
	pflag.Bool("server.tls-disable", false, "Disable TLS entirely for gRPC communication to this Sync node's gRPC server.")
	pflag.String("manager.journal-db", "/var/lib/beegfs/sync/journal.badger", "The path where a journal of all work requests assigned to this node will be kept.")
	pflag.String("manager.job-db", "/var/lib/beegfs/sync/job.badger", "The path where a database of all jobs with active work requests on this node is stored.")
	pflag.Int("manager.active-work-queue-size", 50000, "The number of work requests to keep in memory. Set this as high as possible, ideally large enough it can contain all work requests assigned to this node.")
	pflag.Int("manager.num-workers", runtime.GOMAXPROCS(0), "The number of workers used to execute work requests in parallel. By default this is automatically set to the number of CPUs.")
	pflag.String("remote.tls-cert-file", "/etc/beegfs/cert.pem", "Use the specified certificate to verify and encrypt gRPC traffic to the Remote node. Leave empty to only use the system's default certificate pool.")
	pflag.Bool("remote.tls-disable-verification", false, "If TLS verification should be disabled when connecting to BeeGFS Remote (not recommended).")
	pflag.Bool("remote.tls-disable", false, "Disable TLS entirely for gRPC communication to the Remote node.")
	// Hidden flags:
	pflag.Bool("remote.use-http-proxy", false, "Use proxy configured globally or in the environment for gRPC communication to the Remote node.")
	pflag.CommandLine.MarkHidden("remote.use-http-proxy")
	pflag.Int("developer.perf-profiling-port", 0, "Specify a port where performance profiles will be made available on the localhost via pprof (0 disables performance profiling).")
	pflag.CommandLine.MarkHidden("developer.perf-profiling-port")
	pflag.Int("developer.block-profile-rate", 0, "Sample one goroutine blocking event per this many nanoseconds spent blocked and make the results available via pprof (0 disables block profiling). Requires developer.perf-profiling-port to read the results. Try 10000 to start.")
	pflag.CommandLine.MarkHidden("developer.block-profile-rate")
	pflag.Int("developer.mutex-profile-fraction", 0, "Report one out of this many mutex contention events and make the results available via pprof (0 disables mutex profiling). Requires developer.perf-profiling-port to read the results. Try 100 to start.")
	pflag.CommandLine.MarkHidden("developer.mutex-profile-fraction")
	pflag.Bool("developer.dump-config", false, "Dump the full configuration and immediately exit.")
	pflag.CommandLine.MarkHidden("developer.dump-config")

	pflag.CommandLine.SortFlags = false
	pflag.Usage = func() {
		fmt.Fprintf(os.Stderr, "Usage of %s:\n", os.Args[0])
		pflag.PrintDefaults()
		helpText := `
Further info:
	Configuration may be set using a mix of flags, environment variables, and values from a TOML configuration file. 
	Configuration will be merged using the following precedence order (highest->lowest): (1) flags (2) environment variables (3) configuration file (4) defaults.
Using environment variables:
	To specify configuration using environment variables specify %sKEY=VALUE where KEY is the flag name you want to specify in all capitals replacing dots (.) with a double underscore (__) and hyphens (-) with an underscore (_).
	Examples: 
	export %sLOG__DEBUG=true
	export %sCONFIG_FILE=/etc/beegfs/bee-sync.toml
`
		fmt.Fprintf(os.Stderr, helpText, envVarPrefix, envVarPrefix, envVarPrefix)
		os.Exit(0)
	}
	pflag.Parse()

	if printVersion, _ := pflag.CommandLine.GetBool("version"); printVersion {
		fmt.Printf("%s %s (commit: %s, built: %s)\n", binaryName, version, commit, buildTime)
		os.Exit(0)
	}

	if euid := syscall.Geteuid(); euid < 0 || euid > math.MaxUint32 {
		log.Fatalf("effective user ID %d is out of bounds (not a uint32)", euid)
	} else if euid != 0 {
		log.Fatalf("%s must be run with root privileges", binaryName)
	}

	// We initialize ConfigManager first because all components require the initial config to start up.
	cfgMgr, err := configmgr.New(pflag.CommandLine, envVarPrefix, &config.AppConfig{})
	if err != nil {
		log.Fatalf("unable to get initial configuration: %s", err)
	}
	c := cfgMgr.Get()
	initialCfg, ok := c.(*config.AppConfig)
	if !ok {
		log.Fatalf("configuration manager returned invalid configuration (expected BeeSync application configuration)")
	}

	if initialCfg.Developer.DumpConfig {
		fmt.Printf("Dumping AppConfig and exiting...\n\n")
		fmt.Printf("%+v\n", initialCfg)
		os.Exit(0)
	}

	if initialCfg.Developer.PerfProfilingPort != 0 {
		go func() {
			http.ListenAndServe(fmt.Sprintf(":%d", initialCfg.Developer.PerfProfilingPort), nil)
		}()
	}
	if initialCfg.Developer.BlockProfileRate != 0 {
		runtime.SetBlockProfileRate(initialCfg.Developer.BlockProfileRate)
	}
	if initialCfg.Developer.MutexProfileFraction != 0 {
		runtime.SetMutexProfileFraction(initialCfg.Developer.MutexProfileFraction)
	}

	logger, err := logger.New(initialCfg.Log, &initialCfg.Telemetry,
		telemetry.WithServiceName(initialCfg.ServiceName),
		telemetry.WithInstanceID(initialCfg.Server.Address),
		telemetry.WithVersion(version),
	)
	if err != nil {
		log.Fatalf("unable to initialize logger: %s", err)
	}
	// Logger must be shut down last; the OTel exporter's own timeout bounds the flush.
	defer func() {
		if err := logger.Shutdown(context.Background()); err != nil {
			log.Printf("error during logger shutdown: %v", err)
		}
	}()

	err = ctl.InitLoggerFromExternal(logger.With(zap.String("component", "ctl")))
	if err != nil {
		logger.Fatal("unable to initialize ctl logging", zap.Error(err))
	}

	cfgMgr.AddListener(logger)

	logger.Info("<=== BeeSync Initialized ===>")
	logger.Info("start-of-day", zap.String("application", binaryName), zap.String("version", version), zap.String("commit", commit), zap.String("built", buildTime))
	// Resolve the mount once. The client checks, connection authentication and CTL all follow its
	// BeeGFS client. BeeGFSClient() also sets CTL's mount, which must happen here on the main
	// goroutine: CTL sets it without a lock on the first call, and workers call BeeGFSClient() from
	// many goroutines. The rest of CTL is configured when Remote pushes its configuration (see
	// SetMount).
	logger.Info("checking BeeGFS mount point")
	// If we hang here, probably BeeGFS itself is not reachable.
	mountPoint, err := ctl.BeeGFSClient(initialCfg.MountPoint)
	if err != nil {
		logger.Fatal("unable to access BeeGFS mount point", zap.Error(err))
	}

	// Create a channel to receive OS signals to coordinate graceful shutdown:
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM, syscall.SIGINT)
	// This context signals the application has received one of the above signals. It is used by the
	// main goroutine to understand when it should start a coordinated/ordered graceful shutdown of
	// all components. Generally it should not be used by individual components to coordinate their
	// shutdown, except if they require a context as part of their setup method to request
	// cancellation of any goroutines that may otherwise block shutdown.
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-sigs
		cancel()
	}()

	// Sanity check mount point config. This was only added in 8.1 and we want Sync to be
	// backwards compatible, so it is only enforced if the parameter exists and is set incorrectly.
	procFsClients, procFsErr := procfs.GetBeeGFSClients(ctx, procfs.GetBeeGFSClientsConfig{FilterByMounts: []string{mountPoint.GetMountPath()}}, logger)
	if procFsErr != nil {
		logger.Warn("unable to verify BeeGFS client configuration: unable to fetch configuration from /proc/fs/beegfs (ignoring)", zap.Error(procFsErr))
	} else if len(procFsClients) != 1 {
		logger.Warn("unable to verify BeeGFS client configuration: expected exactly one entry in /proc/fs/beegfs for this mount point (ignoring)", zap.String("mountPoint", mountPoint.GetMountPath()))
	} else {
		res, ok := procFsClients[0].Config["sysBypassFileAccessCheckOnMeta"]
		if ok {
			if res != "1" {
				logger.Fatal("invalid BeeGFS client configuration found: the mount point used by sync must be configured with 'sysBypassFileAccessCheckOnMeta = true' (no other applications should use this mount point)")
			}
		} else {
			logger.Warn("the BeeGFS client version does not appear to support file locking: parameter 'sysBypassFileAccessCheckOnMeta' was not found in the client configuration (ignoring)")
		}
	}
	clientFound := procFsErr == nil && len(procFsClients) == 1

	// Connection authentication follows this node's BeeGFS client, with [auth] only as a fallback.
	// Remote never decides it (see package connauth).
	authState, err := connauth.FromMount(ctx, mountPoint.GetMountPath(), initialCfg.Auth, logger)
	if err != nil {
		logger.Fatal("unable to determine BeeGFS connection authentication", zap.Error(err))
	}
	if err := beeremote.RemoveLegacyAuthFile(authState.AuthFile); err != nil {
		logger.Warn("unable to remove the copy of the auth secret written by an earlier version", zap.Error(err))
	}
	initialCfg.BeeRemote.SetAuth(authState.Secret, authState.AuthFile)
	initialCfg.BeeRemote.SetMount(mountPoint.GetMountPath(), clientFound, logger)

	beeRemoteClient, err := beeremote.New(initialCfg.BeeRemote)
	if err != nil {
		logger.Fatal("failed to initialize Remote gRPC client", zap.Error(err))
	}

	workMgr, err := workmgr.NewAndStart(logger, initialCfg.WorkMgr, beeRemoteClient, mountPoint)
	if err != nil {
		logger.Fatal("failed to initialize work manager", zap.Error(err))
	}

	buildInfo := &flex.BuildInfo{BinaryName: binaryName, Version: version, Commit: commit, BuildTime: buildTime}
	jobServer, err := server.New(logger, initialCfg.Server, workMgr, buildInfo, capabilities, authState.Secret)
	if err != nil {
		logger.Fatal("failed to initialize Sync gRPC server", zap.Error(err))
	}
	// Most components should not shutdown unexpectedly once they are started, but anything that
	// might should return an error on this channel signalling the application to shutdown. Increase
	// the channel size as needed if other components may also use this channel to log errors.
	errChan := make(chan error, 2)
	jobServer.ListenAndServe(errChan)

	// Block and wait for a shutdown signal:
	select {
	case err := <-errChan:
		logger.Error("component terminated unexpectedly", zap.Error(err))
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	}

	// Shutdown is ordered so this node is never unreachable while it still has work to finish.
	// Draining stops Remote from assigning new work but leaves the server listening, so Remote can
	// still cancel or update what is already assigned here and is told this node is draining rather
	// than inferring it from a refused connection. Only once the work manager has drained is the
	// server actually stopped, and the Remote client is closed last because workers use it to report
	// results and submit job requests right up until they return.
	jobServer.Drain()
	workMgr.Stop()
	jobServer.Stop()
	beeRemoteClient.Disconnect()
	logger.Info("shutdown all components, exiting")
}
