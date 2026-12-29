package cli

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/spf13/cobra"

	"github.com/npcomplete777/clickhouse-frontend/internal/controlstore"
	"github.com/npcomplete777/clickhouse-frontend/internal/controlstore/postgres"
	"github.com/npcomplete777/clickhouse-frontend/internal/controlstore/sqlite"
	"github.com/npcomplete777/clickhouse-frontend/internal/otlp"
	"github.com/npcomplete777/clickhouse-frontend/internal/seed"
	"github.com/npcomplete777/clickhouse-frontend/internal/server"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage/byoc"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage/localchdb"
	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
	"github.com/npcomplete777/clickhouse-frontend/ui"
)

// Options configures the OSS vs Enterprise entrypoint binary with zero ee/* imports in internal/.
type Options struct {
	Edition          string
	Version          string
	PolicyMutator    plugin.ASTPolicyMutator
	SimPolicyMutator plugin.ASTPolicyMutator
	FinOpsEnhancer   server.FinOpsEnhancerFunc
	AuthProvider     plugin.AuthProvider
}

func Execute(opts Options) {
	if opts.Edition == "" {
		opts.Edition = "oss"
	}
	if opts.Version == "" {
		opts.Version = "0.1.0"
	}

	var listenAddr string
	var statePath string
	var postgresDSN string
	var chEndpoint string
	var chProtocol string
	var chDatabase string
	var chUser string
	var chPassword string
	var otlpGRPCAddr string
	var otlpHTTPAddr string

	home, _ := os.UserHomeDir()
	defaultState := filepath.Join(home, ".granule", "control.sqlite")

	rootCmd := &cobra.Command{
		Use:   "granule",
		Short: "Granule — Schema-adaptive observability, query guardrails & FinOps workbench for ClickHouse",
	}

	rootCmd.PersistentFlags().StringVar(&statePath, "state-db", defaultState, "Path to SQLite control-plane metadata database")
	rootCmd.PersistentFlags().StringVar(&postgresDSN, "postgres-dsn", os.Getenv("GRANULE_POSTGRES_DSN"), "Optional PostgreSQL DSN for stateless multi-tenant ControlStore")
	rootCmd.PersistentFlags().StringVar(&chEndpoint, "clickhouse-addr", "127.0.0.1:9000", "ClickHouse endpoint (host:port or DSN)")
	rootCmd.PersistentFlags().StringVar(&chProtocol, "protocol", "native", "ClickHouse protocol (native, native_tls, http, http_tls, chdb)")
	rootCmd.PersistentFlags().StringVar(&chDatabase, "database", "meridian", "Default ClickHouse database")
	rootCmd.PersistentFlags().StringVar(&chUser, "user", "default", "ClickHouse username")
	rootCmd.PersistentFlags().StringVar(&chPassword, "password", "", "ClickHouse password")

	devCmd := &cobra.Command{
		Use:   "dev",
		Short: "Launch local developer sandbox with auto-seeded datasets + built-in :4317/:4318 OTLP gRPC & HTTP receivers",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runServer(cmd.Context(), opts, listenAddr, statePath, postgresDSN, chEndpoint, chProtocol, chDatabase, chUser, chPassword, otlpGRPCAddr, otlpHTTPAddr, true)
		},
	}
	devCmd.Flags().StringVar(&listenAddr, "listen", "127.0.0.1:8080", "HTTP control plane & UI listen address")
	devCmd.Flags().StringVar(&otlpGRPCAddr, "otlp-grpc", "127.0.0.1:4317", "Embedded OTLP/gRPC receiver listen address (empty to disable)")
	devCmd.Flags().StringVar(&otlpHTTPAddr, "otlp-http", "127.0.0.1:4318", "Embedded OTLP/HTTP receiver listen address (empty to disable)")

	var serveOTLPGRPC, serveOTLPHTTP string
	serveCmd := &cobra.Command{
		Use:   "serve",
		Short: "Run DBA-safe BYOC ClickHouse control plane & embedded UI",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runServer(cmd.Context(), opts, listenAddr, statePath, postgresDSN, chEndpoint, chProtocol, chDatabase, chUser, chPassword, serveOTLPGRPC, serveOTLPHTTP, false)
		},
	}
	serveCmd.Flags().StringVar(&listenAddr, "listen", "0.0.0.0:8080", "HTTP control plane & UI listen address")
	serveCmd.Flags().StringVar(&serveOTLPGRPC, "otlp-grpc", "", "Optional standalone OTLP/gRPC receiver listen address")
	serveCmd.Flags().StringVar(&serveOTLPHTTP, "otlp-http", "", "Optional standalone OTLP/HTTP receiver listen address")

	seedCmd := &cobra.Command{
		Use:   "seed",
		Short: "Seed or reset realistic OTel logs, GenAI agent traces, and brownfield commerce datasets",
		RunE: func(cmd *cobra.Command, _ []string) error {
			srv, cleanup, err := bootstrapServer(cmd.Context(), opts, statePath, postgresDSN, chEndpoint, chProtocol, chDatabase, chUser, chPassword, true, true, false)
			if err != nil {
				return err
			}
			defer cleanup()
			_ = srv
			log.Printf("Seed complete on database %q.", chDatabase)
			return nil
		},
	}

	mcpCmd := &cobra.Command{
		Use:   "mcp",
		Short: "Run guarded Model Context Protocol (MCP) server over stdio for AI/SRE coding agents",
		RunE: func(cmd *cobra.Command, _ []string) error {
			srv, cleanup, err := bootstrapServer(cmd.Context(), opts, statePath, postgresDSN, chEndpoint, chProtocol, chDatabase, chUser, chPassword, false, false, false)
			if err != nil {
				return err
			}
			defer cleanup()
			mcpSrv := srv.MCPService().BuildMCPServer()
			return mcpSrv.Run(cmd.Context(), &mcp.StdioTransport{})
		},
	}

	var demoGRPC, demoHTTP string
	var demoTraces, demoConcurrency int
	demoTrafficCmd := &cobra.Command{
		Use:   "demo-traffic",
		Short: "Blast live multi-service OTLP traces, logs, and metrics into :4317/:4318 receivers",
		RunE: func(cmd *cobra.Command, _ []string) error {
			sum, err := otlp.RunDemoTraffic(cmd.Context(), otlp.DemoTrafficOptions{
				GRPCEndpoint: demoGRPC,
				HTTPEndpoint: demoHTTP,
				Traces:       demoTraces,
				Concurrency:  demoConcurrency,
			})
			if err != nil {
				return err
			}
			fmt.Printf(
				"[demo-traffic] Ingested %d traces (%d spans, %d logs, %d metrics) in %dms — %.1f events/sec (sample trace_id=%s)\n",
				sum.TracesSent, sum.SpansSent, sum.LogsSent, sum.MetricsSent, sum.ElapsedMs, sum.EventsPerSec, sum.SampleTraceID,
			)
			return nil
		},
	}
	demoTrafficCmd.Flags().StringVar(&demoGRPC, "otlp-grpc", "127.0.0.1:4317", "Target OTLP/gRPC endpoint")
	demoTrafficCmd.Flags().StringVar(&demoHTTP, "otlp-http", "127.0.0.1:4318", "Target OTLP/HTTP endpoint")
	demoTrafficCmd.Flags().IntVar(&demoTraces, "traces", 400, "Number of correlated multi-span traces to emit")
	demoTrafficCmd.Flags().IntVar(&demoConcurrency, "concurrency", 8, "Concurrent OTLP exporter workers")

	rootCmd.AddCommand(devCmd, serveCmd, seedCmd, mcpCmd, demoTrafficCmd)
	if err := rootCmd.Execute(); err != nil {
		os.Exit(1)
	}
}

func parseDSNOrAddr(addr, proto, db, user, pass string) (string, string, string, string, string) {
	if strings.Contains(addr, "://") {
		if u, err := url.Parse(addr); err == nil {
			switch u.Scheme {
			case "http":
				proto = "http"
			case "https":
				proto = "http_tls"
			case "clickhouses":
				proto = "native_tls"
			default:
				proto = "native"
			}
			addr = u.Host
			if u.User != nil {
				if u.User.Username() != "" {
					user = u.User.Username()
				}
				if p, ok := u.User.Password(); ok {
					pass = p
				}
			}
			if trimmedDB := strings.TrimPrefix(u.Path, "/"); trimmedDB != "" {
				db = trimmedDB
			}
		}
	}
	return addr, proto, db, user, pass
}

func bootstrapServer(
	ctx context.Context,
	opts Options,
	statePath, postgresDSN, chEndpoint, chProtocol, chDatabase, chUser, chPassword string,
	devMode bool,
	forceReseed bool,
	allowOTLPWrites bool,
) (*server.Server, func(), error) {
	addr, proto, db, user, pass := parseDSNOrAddr(chEndpoint, chProtocol, chDatabase, chUser, chPassword)

	var store controlstore.ControlStore
	var err error
	if postgresDSN != "" {
		store, err = postgres.Open(postgresDSN, "")
	} else {
		store, err = sqlite.Open(statePath, "")
	}
	if err != nil {
		return nil, nil, fmt.Errorf("open controlstore: %w", err)
	}

	localProv, err := localchdb.NewProvider("")
	if err != nil {
		_ = store.Close()
		return nil, nil, err
	}
	byocProv := byoc.NewProvider()

	mode := storage.ModeBYOCCluster
	readOnly := !allowOTLPWrites
	connName := "BYOC ClickHouse Cluster"
	if devMode {
		mode = storage.ModeLocalChDB
		readOnly = false
		connName = "Local Developer ClickHouse Sandbox"
	}

	defaultConn := storage.ConnectionConfig{
		ID:              "default",
		Name:            connName,
		Mode:            mode,
		Protocol:        proto,
		Endpoints:       []string{addr},
		Database:        db,
		Auth:            storage.AuthCredentials{Username: user, Password: pass},
		ReadOnly:        readOnly,
		InitialWakeWait: 30 * time.Second,
		QueryTimeout:    30 * time.Second,
	}
	if err := store.UpsertConnection(ctx, defaultConn); err != nil {
		_ = store.Close()
		return nil, nil, fmt.Errorf("register default connection: %w", err)
	}

	srv := server.New(server.Config{
		Edition:          opts.Edition,
		Version:          opts.Version,
		Store:            store,
		PolicyMutator:    opts.PolicyMutator,
		SimPolicyMutator: opts.SimPolicyMutator,
		FinOpsEnhancer:   opts.FinOpsEnhancer,
		AuthProvider:     opts.AuthProvider,
		EmbeddedUI:       ui.Assets(),
		DefaultConnID:    "default",
		Providers: map[storage.DeploymentMode]storage.StorageProvider{
			storage.ModeLocalChDB:   localProv,
			storage.ModeBYOCCluster: byocProv,
		},
	})

	cleanup := func() {
		srv.Close()
		_ = localProv.Close()
		_ = byocProv.Close()
		_ = store.Close()
	}

	if devMode {
		conn, _, err := srv.GetEngineConn(ctx, "default")
		if err != nil {
			cleanup()
			return nil, nil, fmt.Errorf("connect to ClickHouse at %s: %w", addr, err)
		}
		// Check if multi-schema tables (e.g. otel.traces) already exist before seeding meridian
		existingUserTables, _ := conn.IntrospectCatalog(ctx, "")
		hasMultiSchema := false
		for _, t := range existingUserTables {
			if t.Database == "otel" && t.Name == "traces" {
				hasMultiSchema = true
				break
			}
		}

		if wConn, ok := conn.(storage.WritableEngineConn); ok && (!hasMultiSchema || forceReseed) {
			sum, err := seed.EnsureDemoWorkspace(ctx, "default", wConn, store, db, forceReseed)
			if err != nil {
				cleanup()
				return nil, nil, fmt.Errorf("seed local workspace: %w", err)
			}
			log.Printf("[granule] Workspace %q ready (ledger=%d, logs=%d, spans=%d, lenses=%d)",
				sum.Database, sum.LedgerEvents, sum.RuntimeLogs, sum.DistributedSpans, sum.LensesCreated)

			go func() {
				ticker := time.NewTicker(45 * time.Second)
				defer ticker.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case <-ticker.C:
						seed.MaintainSandboxFreshness(ctx, "default", wConn, store, db)
					}
				}
			}()
		}
	}

	// Auto-discover and mount DatasetLenses across all user schemas (otel, genai, commerce, meridian, system.query_log)
	if added, aErr := srv.EnsureAutoLenses(ctx, "default"); aErr == nil && added > 0 {
		log.Printf("[granule] Auto-mounted %d Semantic Dataset Lenses from ClickHouse catalog", added)
	}

	return srv, cleanup, nil
}

func runServer(
	ctx context.Context,
	opts Options,
	listenAddr, statePath, postgresDSN, chEndpoint, chProtocol, chDatabase, chUser, chPassword, otlpGRPCAddr, otlpHTTPAddr string,
	devMode bool,
) error {
	allowOTLP := devMode || otlpGRPCAddr != "" || otlpHTTPAddr != ""
	srv, cleanup, err := bootstrapServer(ctx, opts, statePath, postgresDSN, chEndpoint, chProtocol, chDatabase, chUser, chPassword, devMode, false, allowOTLP)
	if err != nil {
		return err
	}
	defer cleanup()

	var otlpGroup *otlp.ServerGroup
	if otlpGRPCAddr != "" || otlpHTTPAddr != "" {
		sg, oErr := srv.OTLPReceiver().StartListeners(ctx, otlpGRPCAddr, otlpHTTPAddr)
		if oErr != nil {
			// In dev mode, warn if default :4317/:4318 is already occupied by an external collector instead of crashing UI startup
			if devMode {
				log.Printf("[granule] Warning: standalone OTLP listener bind (%s / %s) skipped: %v (HTTP /v1/* still active on %s)",
					otlpGRPCAddr, otlpHTTPAddr, oErr, listenAddr)
			} else {
				return fmt.Errorf("start OTLP listeners: %w", oErr)
			}
		} else {
			otlpGroup = sg
			log.Printf("[granule] Embedded OTLP receivers active — gRPC=%s HTTP=%s", sg.GRPCAddr(), sg.HTTPAddr())
		}
	}
	defer func() {
		if otlpGroup != nil {
			shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = otlpGroup.Close(shutCtx)
		}
	}()

	httpSrv := &http.Server{
		Addr:              listenAddr,
		Handler:           srv.Router(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if otlpGroup != nil {
			_ = otlpGroup.Close(shutCtx)
		}
		_ = httpSrv.Shutdown(shutCtx)
	}()

	log.Printf("[granule %s v%s] Listening on http://%s",
		strings.ToUpper(opts.Edition), opts.Version, listenAddr)
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}
