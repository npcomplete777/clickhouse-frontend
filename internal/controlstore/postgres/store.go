package postgres

import (
	"fmt"

	"github.com/npcomplete777/clickhouse-frontend/internal/controlstore"
)

// Open returns a PostgreSQL-backed ControlStore for horizontally scaled multi-tenant deployments.
// In Phase 1 OSS/single-node builds, use internal/controlstore/sqlite; Phase 4 wires pgx/v5 here
// behind the identical ControlStore contract.
func Open(dsn, _ string) (controlstore.ControlStore, error) {
	return nil, fmt.Errorf("postgres controlstore driver not configured for dsn %q (use sqlite in single-binary mode)", dsn)
}
