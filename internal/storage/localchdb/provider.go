//go:build !nochdb

package localchdb

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage/byoc"
)

// Provider manages the local developer sandbox mode (ModeLocalChDB).
// In local mode, workspaces share a single managed local directory (~/.granule/chdb)
// and isolate workloads via logical ClickHouse DATABASE namespaces, attaching seamlessly
// to an in-process or local ClickHouse daemon socket/port with write/ingest enabled.
type Provider struct {
	mu       sync.Mutex
	dataPath string
	delegate *byoc.Provider
}

func NewProvider(dataPath string) (*Provider, error) {
	if dataPath == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			home = "."
		}
		dataPath = filepath.Join(home, ".granule", "chdb")
	}
	if err := os.MkdirAll(dataPath, 0o755); err != nil {
		return nil, fmt.Errorf("init local chdb workspace %s: %w", dataPath, err)
	}
	return &Provider{
		dataPath: dataPath,
		delegate: byoc.NewProviderWithMode(storage.ModeLocalChDB),
	}, nil
}

func (p *Provider) Mode() storage.DeploymentMode {
	return storage.ModeLocalChDB
}

func (p *Provider) DataPath() string {
	return p.dataPath
}

func (p *Provider) Open(ctx context.Context, cfg storage.ConnectionConfig) (storage.EngineConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	localCfg := cfg
	localCfg.Mode = storage.ModeLocalChDB
	localCfg.ReadOnly = false // Local sandbox permits OTLP ingest and fixture seeding
	if len(localCfg.Endpoints) == 0 {
		localCfg.Endpoints = []string{"127.0.0.1:9000"}
	}
	if localCfg.Protocol == "" || localCfg.Protocol == "chdb" {
		localCfg.Protocol = "native"
	}
	conn, err := p.delegate.Open(ctx, localCfg)
	if err != nil && localCfg.Database != "" && localCfg.Database != "default" && strings.Contains(err.Error(), "does not exist") {
		bootCfg := localCfg
		bootCfg.Database = "default"
		if bootConn, bErr := p.delegate.Open(ctx, bootCfg); bErr == nil {
			if w, ok := bootConn.(storage.WritableEngineConn); ok {
				_ = w.ExecDDL(ctx, fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", strings.ReplaceAll(localCfg.Database, "`", "")))
			}
			_ = bootConn.Close()
			return p.delegate.Open(ctx, localCfg)
		}
	}
	return conn, err
}

func (p *Provider) Close() error {
	return p.delegate.Close()
}
