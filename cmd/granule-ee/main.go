package main

import (
	"context"

	eefinops "github.com/npcomplete777/clickhouse-frontend/ee/finops"
	"github.com/npcomplete777/clickhouse-frontend/ee/quotas"
	"github.com/npcomplete777/clickhouse-frontend/ee/rbac"
	"github.com/npcomplete777/clickhouse-frontend/internal/cli"
	ossfinops "github.com/npcomplete777/clickhouse-frontend/internal/finops"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
)

func main() {
	compositePolicy := quotas.NewCompositeEnterprisePolicy(rbac.NewMutator(), quotas.NewQuotaManager())

	cli.Execute(cli.Options{
		Edition:          "ee",
		Version:          "0.1.0",
		PolicyMutator:    compositePolicy,
		SimPolicyMutator: compositePolicy,
		FinOpsEnhancer: func(ctx context.Context, conn storage.EngineConn, dbFilter string) (*ossfinops.Snapshot, any, any, error) {
			rep, err := eefinops.AnalyzeEnterpriseFinOps(ctx, conn, dbFilter)
			if err != nil {
				return nil, nil, nil, err
			}
			return rep.Snapshot, rep.PKMissHeatmap, rep.VerifiedRecommendations, nil
		},
		AuthProvider: plugin.HeaderSimAuthProvider{},
	})
}
