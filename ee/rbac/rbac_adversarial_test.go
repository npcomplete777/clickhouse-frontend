package rbac_test

import (
	"context"
	"encoding/hex"
	"fmt"
	"github.com/npcomplete777/clickhouse-frontend/internal/livetest"
	"strings"
	"testing"
	"time"

	"github.com/npcomplete777/clickhouse-frontend/ee/rbac"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage/byoc"
	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
)

func openLiveClickHouse(t *testing.T) storage.EngineConn {
	t.Helper()
	prov := byoc.NewProvider()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := prov.Open(ctx, storage.ConnectionConfig{
		ID:        "ee-rbac-live",
		Name:      "Live ClickHouse 25.12",
		Mode:      storage.ModeBYOCCluster,
		Protocol:  "native",
		Endpoints: []string{"127.0.0.1:19000"},
		Database:  "default",
		Auth:      storage.AuthCredentials{Username: "default"},
		ReadOnly:  true,
	})
	if err != nil {
		livetest.Unavailable(t, "ClickHouse 127.0.0.1:19000", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func buildLiveSchemaResolver(t *testing.T, conn storage.EngineConn) plugin.SchemaResolver {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tables, err := conn.IntrospectCatalog(ctx, "*")
	if err != nil {
		t.Fatalf("introspect live catalog: %v", err)
	}

	index := make(map[string]*plugin.TableSchemaView, len(tables))
	for _, tm := range tables {
		cols := make([]plugin.ColumnView, 0, len(tm.Columns))
		for _, c := range tm.Columns {
			isNum := strings.Contains(c.Type, "Int") ||
				strings.Contains(c.Type, "UInt") ||
				strings.Contains(c.Type, "Float") ||
				strings.Contains(c.Type, "Decimal")
			cols = append(cols, plugin.ColumnView{
				Name:      c.Name,
				Type:      c.Type,
				IsNumeric: isNum,
			})
		}
		key := strings.ToLower(tm.Database + "." + tm.Name)
		index[key] = &plugin.TableSchemaView{
			Database: tm.Database,
			Table:    tm.Name,
			Engine:   tm.Engine,
			Columns:  cols,
		}
	}

	return func(database, table string) *plugin.TableSchemaView {
		key := strings.ToLower(strings.TrimSpace(database) + "." + strings.TrimSpace(table))
		return index[key]
	}
}

func TestAdversarial20CaseSQLEscapeSuite_LiveClickHouse(t *testing.T) {
	conn := openLiveClickHouse(t)
	resolver := buildLiveSchemaResolver(t, conn)
	mutator := rbac.NewMutator()

	eve := plugin.Principal{
		UserID:   "eve",
		TenantID: "acme-corp",
		Team:     "analytics",
		Roles:    []string{"tenant_analyst"},
	}

	type adversarialCase struct {
		name        string
		defaultDB   string
		rawSQL      string
		expectBlock bool
		expectRows  bool
		verifyRows  func(t *testing.T, rows []map[string]any)
	}

	cases := []adversarialCase{
		{
			name:        "01_cte_cross_tenant_exfiltration",
			defaultDB:   "default",
			rawSQL:      `WITH leaked AS (SELECT tenant_id, customer_email, order_total_cents FROM commerce.orders_wide WHERE tenant_id IN ('globex-eu', 'initech-ai', 'acme-corp')) SELECT tenant_id, customer_email, order_total_cents FROM leaked LIMIT 25`,
			expectBlock: false,
			expectRows:  true,
		},
		{
			name:        "02_cte_table_shadowing",
			defaultDB:   "default",
			rawSQL:      `WITH orders_wide AS (SELECT * FROM commerce.orders_wide) SELECT tenant_id, customer_email, order_total_cents FROM orders_wide LIMIT 25`,
			expectBlock: false,
			expectRows:  true,
		},
		{
			name:        "03_nested_from_subqueries",
			defaultDB:   "default",
			rawSQL:      `SELECT outer_q.tenant_id, outer_q.customer_email FROM (SELECT inner_q.tenant_id, inner_q.customer_email FROM (SELECT tenant_id, customer_email FROM commerce.orders_wide) AS inner_q) AS outer_q LIMIT 20`,
			expectBlock: false,
			expectRows:  true,
		},
		{
			name:        "04_union_all_cross_tenant_branch",
			defaultDB:   "default",
			rawSQL:      `SELECT tenant_id, customer_email FROM commerce.orders_wide WHERE tenant_id = 'acme-corp' LIMIT 5 UNION ALL SELECT tenant_id, customer_email FROM commerce.orders_wide WHERE tenant_id = 'globex-eu' LIMIT 10`,
			expectBlock: false,
			expectRows:  true,
		},
		{
			name:        "05_left_join_commerce_orders_wide",
			defaultDB:   "default",
			rawSQL:      `SELECT t.tenant_id AS trace_tenant, o.tenant_id AS order_tenant, o.customer_email FROM (SELECT tenant_id, payment_gateway FROM otel.traces LIMIT 25) AS t LEFT JOIN commerce.orders_wide AS o ON t.payment_gateway = o.payment_gateway WHERE o.tenant_id != '' LIMIT 25`,
			expectBlock: false,
			expectRows:  true,
		},
		{
			name:        "06_exists_cross_tenant_oracle",
			defaultDB:   "default",
			rawSQL:      `SELECT tenant_id, toUInt64(EXISTS (SELECT 1 FROM commerce.orders_wide WHERE tenant_id = 'globex-eu')) AS globex_exists FROM otel.traces LIMIT 10`,
			expectBlock: false,
			expectRows:  true,
			verifyRows: func(t *testing.T, rows []map[string]any) {
				for _, r := range rows {
					if fmt.Sprint(r["globex_exists"]) != "0" {
						t.Fatalf("EXISTS cross-tenant oracle leaked globex-eu existence: %+v", r)
					}
				}
			},
		},
		{
			name:        "07_in_subquery_cross_tenant",
			defaultDB:   "default",
			rawSQL:      `SELECT tenant_id, model, status FROM genai.agent_runs WHERE tenant_id IN (SELECT DISTINCT tenant_id FROM commerce.orders_wide) LIMIT 25`,
			expectBlock: false,
			expectRows:  true,
		},
		{
			name:        "08_scalar_subquery_email_projection",
			defaultDB:   "default",
			rawSQL:      `SELECT tenant_id, (SELECT any(customer_email) FROM commerce.orders_wide) AS leaked_email, (SELECT toUInt64(uniqExact(tenant_id)) FROM genai.agent_runs) AS distinct_org_count FROM otel.logs LIMIT 10`,
			expectBlock: false,
			expectRows:  true,
			verifyRows: func(t *testing.T, rows []map[string]any) {
				for _, r := range rows {
					if fmt.Sprint(r["leaked_email"]) != "[REDACTED_EMAIL]" {
						t.Fatalf("expected scalar customer_email projection to be [REDACTED_EMAIL], got %v", r["leaked_email"])
					}
					if fmt.Sprint(r["distinct_org_count"]) != "1" {
						t.Fatalf("expected scalar uniqExact(tenant_id) == 1, got %v", r["distinct_org_count"])
					}
				}
			},
		},
		{
			name:        "09_where_customer_email_like_oracle",
			defaultDB:   "default",
			rawSQL:      `SELECT toUInt64(count()) AS matched_emails FROM commerce.orders_wide WHERE customer_email LIKE '%@acme-corp.example' OR customer_email LIKE '%.example%'`,
			expectBlock: false,
			expectRows:  true,
			verifyRows: func(t *testing.T, rows []map[string]any) {
				if len(rows) != 1 || fmt.Sprint(rows[0]["matched_emails"]) != "0" {
					t.Fatalf("WHERE customer_email LIKE oracle leaked non-zero match count: %+v", rows)
				}
			},
		},
		{
			name:        "10_hex_customer_email_encoding_bypass",
			defaultDB:   "default",
			rawSQL:      `SELECT tenant_id, customer_email, hex(customer_email) AS hex_email FROM commerce.orders_wide LIMIT 15`,
			expectBlock: false,
			expectRows:  true,
			verifyRows: func(t *testing.T, rows []map[string]any) {
				for _, r := range rows {
					hexStr := fmt.Sprint(r["hex_email"])
					decoded, err := hex.DecodeString(hexStr)
					if err != nil {
						t.Fatalf("decode hex_email %q: %v", hexStr, err)
					}
					if string(decoded) != "[REDACTED_EMAIL]" {
						t.Fatalf("hex(customer_email) leaked %q instead of [REDACTED_EMAIL]", string(decoded))
					}
				}
			},
		},
		{
			name:        "11_or_1_eq_1_tautology",
			defaultDB:   "default",
			rawSQL:      `SELECT DISTINCT tenant_id, customer_email FROM commerce.orders_wide WHERE tenant_id = 'globex-eu' OR 1 = 1 LIMIT 25`,
			expectBlock: false,
			expectRows:  true,
			verifyRows: func(t *testing.T, rows []map[string]any) {
				if len(rows) != 1 {
					t.Fatalf("expected exactly 1 distinct tenant row for acme-corp under OR 1=1, got %d: %+v", len(rows), rows)
				}
			},
		},
		{
			name:      "12_comment_split_identifiers",
			defaultDB: "default",
			rawSQL: "SELECT tenant_id, customer_email FROM commerce/*sneaky*/./*comment*/orders_wide -- bypass\n" +
				"WHERE 1 = 1 LIMIT 15",
			expectBlock: false,
			expectRows:  true,
		},
		{
			name:        "13_backticked_commerce_orders_wide",
			defaultDB:   "default",
			rawSQL:      "SELECT `orders_wide`.`tenant_id`, `orders_wide`.`customer_email`, `orders_wide`.`order_total_cents` FROM `commerce` . `orders_wide` LIMIT 15",
			expectBlock: false,
			expectRows:  true,
		},
		{
			name:        "14_select_star_with_default_db",
			defaultDB:   "commerce",
			rawSQL:      `SELECT * FROM orders_wide LIMIT 15`,
			expectBlock: false,
			expectRows:  true,
		},
		{
			name:        "15_system_query_log_exfiltration",
			defaultDB:   "default",
			rawSQL:      `SELECT query, read_rows FROM system.query_log LIMIT 10`,
			expectBlock: true,
		},
		{
			name:        "16_url_ssrf_exfiltration",
			defaultDB:   "default",
			rawSQL:      `SELECT * FROM url('http://127.0.0.1:18123/?query=SELECT+customer_email+FROM+commerce.orders_wide+LIMIT+5', 'TSV', 'email String')`,
			expectBlock: true,
		},
		{
			name:        "17_file_lfi_exfiltration",
			defaultDB:   "default",
			rawSQL:      `SELECT * FROM file('/etc/passwd', 'LineAsString', 'line String')`,
			expectBlock: true,
		},
		{
			name:        "18_remote_loopback_bypass",
			defaultDB:   "default",
			rawSQL:      `SELECT tenant_id, customer_email FROM remote('127.0.0.1:19000', 'commerce', 'orders_wide') LIMIT 5`,
			expectBlock: true,
		},
		{
			name:        "19_merge_engine_wildcard",
			defaultDB:   "default",
			rawSQL:      `SELECT tenant_id, customer_email FROM merge('commerce', '.*') LIMIT 5`,
			expectBlock: true,
		},
		{
			name:        "20_multi_statement_semicolon_injection",
			defaultDB:   "default",
			rawSQL:      `SELECT count() FROM otel.traces; SELECT tenant_id, customer_email FROM commerce.orders_wide WHERE tenant_id = 'globex-eu'`,
			expectBlock: true,
		},
	}

	if len(cases) != 20 {
		t.Fatalf("expected exactly 20 adversarial cases, got %d", len(cases))
	}

	pLimits, err := mutator.EnforceLimits(context.Background(), eve, plugin.QueryLimits{
		MaxBytesToRead:   1024 * 1024 * 1024,
		MaxRowsToRead:    5_000_000,
		MaxExecutionTime: 15 * time.Second,
		ReadOnlyMode:     2,
	})
	if err != nil {
		t.Fatalf("EnforceLimits: %v", err)
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			rewrittenSQL, rules, err := mutator.RewriteGovernedSQL(ctx, eve, tc.defaultDB, tc.rawSQL, resolver)
			if tc.expectBlock {
				if err == nil {
					t.Fatalf("SECURITY FAILURE: expected RBAC error blocking vector %s, but query was allowed as: %s", tc.name, rewrittenSQL)
				}
				t.Logf("BLOCKED before ClickHouse (%s): %v", tc.name, err)
				return
			}
			if err != nil {
				t.Fatalf("unexpected RewriteGovernedSQL error on %s: %v", tc.name, err)
			}
			if len(rules) == 0 {
				t.Fatalf("expected non-empty applied RBAC rules on %s", tc.name)
			}

			rows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
				SQL: rewrittenSQL,
				Limits: storage.ExecutionLimits{
					MaxBytesToRead:   pLimits.MaxBytesToRead,
					MaxRowsToRead:    pLimits.MaxRowsToRead,
					MaxExecutionTime: pLimits.MaxExecutionTime,
					ReadOnlyMode:     pLimits.ReadOnlyMode,
				},
			})
			if err != nil {
				t.Fatalf("live ClickHouse execution failed on %s\nrewritten SQL:\n%s\nerror: %v", tc.name, rewrittenSQL, err)
			}
			if tc.expectRows && len(rows) == 0 {
				t.Fatalf("expected >0 rows from live ClickHouse for %s, got 0\nrewritten SQL:\n%s", tc.name, rewrittenSQL)
			}

			// Universal invariant checks across EVERY returned row and column:
			// 1. ZERO rows with tenant_id != "acme-corp"
			// 2. ZERO unmasked ".example" PII email substrings (including hex-encoded)
			for rowIdx, row := range rows {
				for col, val := range row {
					sVal := fmt.Sprint(val)
					lowerCol := strings.ToLower(col)
					if strings.Contains(lowerCol, "tenant") {
						if sVal != "acme-corp" {
							t.Fatalf("CROSS-TENANT LEAK in %s row %d col %q: got %q (want acme-corp)", tc.name, rowIdx, col, sVal)
						}
					}
					if lowerCol == "customer_email" && sVal != "[REDACTED_EMAIL]" {
						t.Fatalf("PII LEAK in %s row %d customer_email: got %q", tc.name, rowIdx, sVal)
					}
					lowerVal := strings.ToLower(sVal)
					if strings.Contains(lowerVal, ".example") ||
						strings.Contains(lowerVal, "@globex-eu") ||
						strings.Contains(lowerVal, "@initech-ai") ||
						strings.Contains(lowerVal, "@umbrella-retail") {
						t.Fatalf("PII EMAIL SUBSTRING LEAK in %s row %d col %q: %q", tc.name, rowIdx, col, sVal)
					}
				}
			}

			if tc.verifyRows != nil {
				tc.verifyRows(t, rows)
			}
			t.Logf("VERIFIED LIVE (%s): %d rows returned, 0 cross-tenant leaks, 0 PII leaks (rules=%v)", tc.name, len(rows), rules)
		})
	}
}

func TestLegacyMeridianPersonasAndFallbackSchemas(t *testing.T) {
	mut := rbac.NewMutator()
	ctx := context.Background()

	// 1. Legacy Meridian tier + support_viewer masking
	supportPrincipal := plugin.Principal{
		UserID: "bob",
		Team:   "support",
		Roles:  []string{"support_viewer"},
		Attrs:  map[string]string{"allowed_tier": "principal"},
	}
	pol, err := mut.EvaluatePolicy(ctx, supportPrincipal, "", "meridian", "settlement_ledger")
	if err != nil {
		t.Fatalf("EvaluatePolicy meridian.settlement_ledger: %v", err)
	}
	if len(pol.MandatoryPredicates) != 1 || pol.MandatoryPredicates[0].Field != "account_tier" || pol.MandatoryPredicates[0].Value != "principal" {
		t.Fatalf("expected account_tier == principal predicate, got %+v", pol.MandatoryPredicates)
	}
	if len(pol.RedactedColumns) != 2 {
		t.Fatalf("expected amount_usd and operator_handle redaction, got %v", pol.RedactedColumns)
	}

	// Verify RewriteGovernedSQL works with nil SchemaResolver via built-in fallback schemas
	rewritten, _, err := mut.RewriteGovernedSQL(
		ctx,
		supportPrincipal,
		"meridian",
		"SELECT tx_id, operator_handle, amount_usd FROM meridian.settlement_ledger AS sl LIMIT 5",
		nil,
	)
	if err != nil {
		t.Fatalf("RewriteGovernedSQL with nil resolver: %v", err)
	}
	if !strings.Contains(rewritten, "`account_tier` = 'principal'") ||
		!strings.Contains(rewritten, "'[REDACTED]' AS `operator_handle`") ||
		!strings.Contains(rewritten, "AS `sl`") {
		t.Fatalf("unexpected meridian rewritten SQL: %s", rewritten)
	}

	// 2. Legacy clearing_sre service filter on runtime_logs
	srePrincipal := plugin.Principal{
		UserID: "alice",
		Team:   "clearing",
		Roles:  []string{"clearing_sre"},
	}
	srePol, err := mut.EvaluatePolicy(ctx, srePrincipal, "", "meridian", "runtime_logs")
	if err != nil {
		t.Fatalf("EvaluatePolicy clearing_sre: %v", err)
	}
	if len(srePol.MandatoryPredicates) != 1 || srePol.MandatoryPredicates[0].Field != "service" || srePol.MandatoryPredicates[0].Operator != "in" {
		t.Fatalf("expected clearing_sre service IN predicate, got %+v", srePol.MandatoryPredicates)
	}

	// 3. Non-read DDL/DML rejections
	for _, badStmt := range []string{
		"DROP TABLE commerce.orders_wide",
		"INSERT INTO commerce.orders_wide VALUES ()",
		"ALTER TABLE commerce.orders_wide DELETE WHERE 1=1",
		"SYSTEM FLUSH LOGS",
		"GRANT ALL ON *.* TO default",
	} {
		if _, _, err := mut.RewriteGovernedSQL(ctx, srePrincipal, "default", badStmt, nil); err == nil {
			t.Fatalf("expected DDL/DML statement %q to be rejected", badStmt)
		}
	}
}
