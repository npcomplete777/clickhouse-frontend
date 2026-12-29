//go:build nochdb

package localchdb

import (
	"context"
	"fmt"

	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
)

// Provider stub compiled when -tags nochdb is used for stateless cloud control-plane images.
type Provider struct{}

func NewProvider(_ string) (*Provider, error) {
	return &Provider{}, nil
}

func (p *Provider) Mode() storage.DeploymentMode {
	return storage.ModeLocalChDB
}

func (p *Provider) DataPath() string {
	return ""
}

func (p *Provider) Open(_ context.Context, _ storage.ConnectionConfig) (storage.EngineConn, error) {
	return nil, fmt.Errorf("local chDB engine is disabled in cloud builds (-tags nochdb)")
}

func (p *Provider) Close() error {
	return nil
}
