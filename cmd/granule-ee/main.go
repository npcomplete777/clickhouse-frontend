package main

import (
	"github.com/npcomplete777/clickhouse-frontend/ee/rbac"
	"github.com/npcomplete777/clickhouse-frontend/internal/cli"
	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
)

func main() {
	cli.Execute(cli.Options{
		Edition:       "ee",
		Version:       "0.1.0",
		PolicyMutator: rbac.NewMutator(),
		AuthProvider:  plugin.HeaderSimAuthProvider{},
	})
}
