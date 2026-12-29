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

	"github.com/npcomplete777/clickhouse-frontend/internal/controlstore/sqlite"
	"github.com/npcomplete777/clickhouse-frontend/internal/seed"
	"github.com/npcomplete777/clickhouse-frontend/internal/server"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage/byoc"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage/localchdb"
	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
	"github.com/npcomplete777/clickhouse-frontend/ui"
)

// Options configures the OSS vs Enterprise entrypoint binary.
type Options struct {
	Edition       string
	Version       string
	PolicyMutator plugin.ASTPolicyMutator
	AuthProvider  plugin.AuthProvider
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
	var chEndpoint string
	var chProtocol string
	var chDatabase string
	var chUser string
	var chPassword string

	home, _ := os.UserHomeDir()
	defaultState := filepath.Join(home, ".granule", "control.sqlite")

	rootCmd := &cobra.Command{
		Use:   "granule",
		Short: "Granule — Schema-adaptive observability, query guardrails & FinOps workbench for ClickHouse",
	}

	rootCmd.PersistentFlags().StringVar(&statePath, "state-db", defaultState, "Path to SQLite control-plane metadata database")
	rootCmd.PersistentFlags().StringVar(&chEndpoint, "clickhouse-addr", "127.0.0.1:9000", "ClickHouse endpoint (host:port or DSN)")
	rootCmd.PersistentFlags().StringVar(&chProtocol, "protocol", "native", "ClickHouse protocol (native, native_tls, http, http_tls)")
	rootCmd.PersistentFlags().StringVar(&chDatabase, "database", "meridian", "Default ClickHouse database")
	rootCmd.PersistentFlags().StringVar(&chUser, "user", "default", "ClickHouse username")
	rootCmd.PersistentFlags().StringVar(&chPassword, "password", "", "ClickHouse password")

	devCmd := &cobra.Command{
		Use:   "dev",
		Short: "Launch local developer sandbox with auto-seeded OTel, AI Trace & Brownfield datasets + built-in OTLP receiver",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runServer(cmd.Context(), opts, listenAddr, statePath, chEndpoint, chProtocol, chDatabase, chUser, chPassword, true)
		},
	}
	devCmd.Flags().StringVar(&listenAddr, "listen", "127.0.0.1:8080", "HTTP control plane & UI listen address")

	serveCmd := &cobra.Command{
		Use:   "serve",
		Short: "Run DBA-safe read-only BYOC ClickHouse control plane & embedded UI",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runServer(cmd.Context(), opts, listenAddr, statePath, chEndpoint, chProtocol, chDatabase, chUser, chPassword, false)
		},
	}
	serveCmd.Flags().StringVar(&listenAddr, "listen", "0.0.0.0:8080", "HTTP control plane & UI listen address")

	seedCmd := &cobra.Command{
		Use:   "seed",
		Short: "Seed or reset realistic OTel logs, GenAI agent traces, and brownfield commerce datasets",
		RunE: func(cmd *cobra.Command, _ []string) error {
			srv, cleanup, err := bootstrapServer(cmd.Context(), opts, statePath, chEndpoint, chProtocol, chDatabase, chUser, chPassword, true, true)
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
			srv, cleanup, err := bootstrapServer(cmd.Context(), opts, statePath, chEndpoint, chProtocol, chDatabase, chUser, chPassword, false, false)
			if err != nil {
				return err
			}
			defer cleanup()
			mcpSrv := srv.MCPService().BuildMCPServer()
			return mcpSrv.Run(cmd.Context(), &mcp.StdioTransport{})
		},
	}

	rootCmd.AddCommand(devCmd, serveCmd, seedCmd, mcpCmd)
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
	statePath, chEndpoint, chProtocol, chDatabase, chUser, chPassword string,
	devMode bool,
	forceReseed bool,
) (*server.Server, func(), error) {
	addr, proto, db, user, pass := parseDSNOrAddr(chEndpoint, chProtocol, chDatabase, chUser, chPassword)

	store, err := sqlite.Open(statePath, "")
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
	readOnly := true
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
		Edition:       opts.Edition,
		Version:       opts.Version,
		Store:         store,
		PolicyMutator: opts.PolicyMutator,
		AuthProvider:  opts.AuthProvider,
		EmbeddedUI:    ui.Assets(),
		DefaultConnID: "default",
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
		if wConn, ok := conn.(storage.WritableEngineConn); ok {
			sum, err := seed.EnsureDemoWorkspace(ctx, "default", wConn, store, db, forceReseed)
			if err != nil {
				cleanup()
				return nil, nil, fmt.Errorf("seed local workspace: %w", err)
			}
			log.Printf("[granule] Workspace %q ready (ledger=%d, logs=%d, spans=%d, lenses=%d)",
				sum.Database, sum.LedgerEvents, sum.RuntimeLogs, sum.DistributedSpans, sum.LensesCreated)

			// Keep local developer sandbox fresh across multi-day runs / laptop sleep cycles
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

	return srv, cleanup, nil
}

func runServer(
	ctx context.Context,
	opts Options,
	listenAddr, statePath, chEndpoint, chProtocol, chDatabase, chUser, chPassword string,
	devMode bool,
) error {
	srv, cleanup, err := bootstrapServer(ctx, opts, statePath, chEndpoint, chProtocol, chDatabase, chUser, chPassword, devMode, false)
	if err != nil {
		return err
	}
	defer cleanup()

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
		_ = httpSrv.Shutdown(shutCtx)
	}()

	log.Printf("[granule %s v%s] Listening on http://%s (OTLP HTTP receiver active on /v1/logs & /v1/traces)",
		strings.ToUpper(opts.Edition), opts.Version, listenAddr)
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}
