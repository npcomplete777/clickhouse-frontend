package main

import (
	"github.com/npcomplete777/clickhouse-frontend/internal/cli"
	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
)

func main() {
	cli.Execute(cli.Options{
		Edition:       "oss",
		Version:       "0.1.0",
		PolicyMutator: plugin.NoopPolicyMutator{},
		AuthProvider:  plugin.HeaderSimAuthProvider{},
	})
}
