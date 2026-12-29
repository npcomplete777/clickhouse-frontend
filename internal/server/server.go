package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"github.com/npcomplete777/clickhouse-frontend/internal/bubbleup"
	"github.com/npcomplete777/clickhouse-frontend/internal/catalog"
	"github.com/npcomplete777/clickhouse-frontend/internal/controlstore"
	"github.com/npcomplete777/clickhouse-frontend/internal/finops"
	"github.com/npcomplete777/clickhouse-frontend/internal/guardrail"
	"github.com/npcomplete777/clickhouse-frontend/internal/mcpserver"
	"github.com/npcomplete777/clickhouse-frontend/internal/otlp"
	"github.com/npcomplete777/clickhouse-frontend/internal/patterns"
	"github.com/npcomplete777/clickhouse-frontend/internal/ql"
	"github.com/npcomplete777/clickhouse-frontend/internal/seed"
	"github.com/npcomplete777/clickhouse-frontend/internal/semantic/presets"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/internal/topology"
	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
	"github.com/npcomplete777/clickhouse-frontend/pkg/semantic"
)

// FinOpsEnhancerFunc is an optional plugin hook wired by commercial builds (ee/finops)
// to enrich cluster snapshots with PK-Miss Heatmaps and EXPLAIN-verified MV/Projection DDLs.
type FinOpsEnhancerFunc func(ctx context.Context, conn storage.EngineConn, dbFilter string) (snap *finops.Snapshot, pkMissHeatmap any, verifiedRecs any, err error)

// Config wires together all storage providers, governance plugins, and embedded UI assets.
type Config struct {
	Edition          string // "oss" or "ee"
	Version          string
	Store            controlstore.ControlStore
	Providers        map[storage.DeploymentMode]storage.StorageProvider
	PolicyMutator    plugin.ASTPolicyMutator
	SimPolicyMutator plugin.ASTPolicyMutator
	FinOpsEnhancer   FinOpsEnhancerFunc
	AuthProvider     plugin.AuthProvider
	EmbeddedUI       fs.FS
	DefaultConnID    string
}

// Server is Granule's stateless HTTP/2, Arrow IPC streaming, SSE telemetry, OTLP, and MCP control plane.
type Server struct {
	cfg       Config
	startedAt time.Time
	catalog   *catalog.Service
	guardrail *guardrail.Engine
	simEE     *guardrail.Engine
	simPolicy plugin.ASTPolicyMutator
	mcp       *mcpserver.Service
	otlp      *otlp.Receiver

	connMu sync.Mutex
	conns  map[string]storage.EngineConn

	evMu        sync.Mutex
	subscribers map[string][]chan storage.ExecutionEvent
	lastEvents  map[string]storage.ExecutionEvent
}

func New(cfg Config) *Server {
	if cfg.Edition == "" {
		cfg.Edition = "oss"
	}
	if cfg.Version == "" {
		cfg.Version = "0.1.0"
	}
	if cfg.PolicyMutator == nil {
		cfg.PolicyMutator = plugin.NoopPolicyMutator{}
	}
	if cfg.AuthProvider == nil {
		cfg.AuthProvider = plugin.HeaderSimAuthProvider{}
	}

	cat := catalog.NewService()
	gr := guardrail.NewEngine(cfg.PolicyMutator)
	simPol := cfg.SimPolicyMutator
	if simPol == nil {
		simPol = cfg.PolicyMutator
	}
	simEE := guardrail.NewEngine(simPol)

	s := &Server{
		cfg:         cfg,
		startedAt:   time.Now(),
		catalog:     cat,
		guardrail:   gr,
		simEE:       simEE,
		simPolicy:   simPol,
		conns:       make(map[string]storage.EngineConn),
		subscribers: make(map[string][]chan storage.ExecutionEvent),
		lastEvents:  make(map[string]storage.ExecutionEvent),
	}

	s.mcp = mcpserver.NewService(cfg.Store, cat, gr, cfg.PolicyMutator, s.GetEngineConn)
	s.otlp = otlp.NewReceiver(s.resolveWritableConn)
	return s
}

func (s *Server) MCPService() *mcpserver.Service {
	return s.mcp
}

func (s *Server) OTLPReceiver() *otlp.Receiver {
	return s.otlp
}

// EnsureAutoLenses introspects all non-system user databases + system.query_log on connID
// and registers zero-copy DatasetLenses for any physical tables not yet mapped in ControlStore.
func (s *Server) EnsureAutoLenses(ctx context.Context, connID string) (int, error) {
	conn, _, err := s.GetEngineConn(ctx, connID)
	if err != nil {
		return 0, err
	}
	existing, _ := s.cfg.Store.ListLenses(ctx, connID)
	byTable := make(map[string]bool, len(existing))
	for _, l := range existing {
		byTable[l.Database+"."+l.Table] = true
	}

	tables, err := conn.IntrospectCatalog(ctx, "")
	if err != nil {
		return 0, err
	}
	if sysTables, sErr := conn.IntrospectCatalog(ctx, "system"); sErr == nil {
		for _, st := range sysTables {
			if st.Name == "query_log" {
				tables = append(tables, st)
				break
			}
		}
	}

	created := 0
	for _, tbl := range tables {
		if strings.HasSuffix(tbl.Name, "_mv") {
			continue
		}
		if byTable[tbl.Database+"."+tbl.Name] {
			continue
		}
		lens := presets.DetectLens(connID, tbl)
		if err := s.cfg.Store.UpsertLens(ctx, lens); err == nil {
			created++
		}
	}
	return created, nil
}

func (s *Server) activePolicyForRequest(r *http.Request, simFlag bool) plugin.ASTPolicyMutator {
	if simFlag ||
		r.Header.Get("X-Granule-Sim-Role") != "" ||
		r.Header.Get("X-Granule-Sim-Tier") != "" ||
		r.Header.Get("X-Granule-Sim-Tenant") != "" {
		return s.simPolicy
	}
	return s.cfg.PolicyMutator
}

func (s *Server) GetEngineConn(ctx context.Context, connID string) (storage.EngineConn, *storage.ConnectionConfig, error) {
	if connID == "" {
		connID = s.cfg.DefaultConnID
	}
	if connID == "" {
		list, err := s.cfg.Store.ListConnections(ctx)
		if err != nil || len(list) == 0 {
			return nil, nil, fmt.Errorf("no ClickHouse connections configured")
		}
		connID = list[0].ID
	}

	cfg, err := s.cfg.Store.GetConnection(ctx, connID)
	if err != nil {
		return nil, nil, err
	}

	s.connMu.Lock()
	if existing, ok := s.conns[connID]; ok {
		s.connMu.Unlock()
		return existing, cfg, nil
	}
	s.connMu.Unlock()

	prov, ok := s.cfg.Providers[cfg.Mode]
	if !ok {
		// Fall back to BYOC provider
		prov = s.cfg.Providers[storage.ModeBYOCCluster]
	}
	if prov == nil {
		return nil, nil, fmt.Errorf("no storage provider registered for mode %q", cfg.Mode)
	}

	conn, err := prov.Open(ctx, *cfg)
	if err != nil {
		return nil, nil, err
	}

	s.connMu.Lock()
	s.conns[connID] = conn
	s.connMu.Unlock()
	return conn, cfg, nil
}

func (s *Server) resolveWritableConn(ctx context.Context) (storage.WritableEngineConn, string, error) {
	conn, cfg, err := s.GetEngineConn(ctx, s.cfg.DefaultConnID)
	if err != nil {
		return nil, "", err
	}
	w, ok := conn.(storage.WritableEngineConn)
	if !ok || cfg.ReadOnly {
		return nil, "", fmt.Errorf("active connection %q is read-only; OTLP ingestion is only enabled in local/dev writable mode", cfg.ID)
	}
	return w, cfg.Database, nil
}

func (s *Server) Close() {
	s.connMu.Lock()
	defer s.connMu.Unlock()
	for id, c := range s.conns {
		_ = c.Close()
		delete(s.conns, id)
	}
}

// Router builds the complete HTTP mux serving REST control-plane endpoints, Arrow streams, SSE events, OTLP, MCP, and SPA assets.
func (s *Server) Router() http.Handler {
	r := chi.NewRouter()
	r.Use(middleware.RealIP)
	r.Use(middleware.Recoverer)
	r.Use(corsMiddleware)

	// Built-in standard OTLP/HTTP receiver routes (:8080/v1/logs, /v1/traces, /v1/metrics)
	r.Post("/v1/logs", s.otlp.HandleLogsHTTP)
	r.Post("/v1/traces", s.otlp.HandleTracesHTTP)
	r.Post("/v1/metrics", s.otlp.HandleMetricsHTTP)

	r.Route("/api/v1", func(api chi.Router) {
		api.Get("/health", s.handleHealth)

		// Connections
		api.Get("/connections", s.handleListConnections)
		api.Post("/connections", s.handleUpsertConnection)
		api.Post("/connections/{id}/test", s.handleTestConnection)
		api.Delete("/connections/{id}", s.handleDeleteConnection)

		// Physical Catalog & Auto-Detection
		api.Get("/catalog/tables", s.handleListCatalogTables)
		api.Post("/semantic/detect", s.handleDetectLens)
		api.Post("/semantic/to-yaml", s.handleLensToYAML)
		api.Post("/semantic/from-yaml", s.handleLensFromYAML)

		// Semantic Dataset Lenses & Saved Views
		api.Get("/lenses", s.handleListLenses)
		api.Post("/lenses", s.handleUpsertLens)
		api.Get("/lenses/{id}", s.handleGetLens)
		api.Get("/lenses/{id}/time-bounds", s.handleGetLensTimeBounds)
		api.Get("/lenses/{id}/yaml", s.handleExportLensYAML)
		api.Post("/lenses/import-yaml", s.handleImportLensYAML)
		api.Delete("/lenses/{id}", s.handleDeleteLens)

		api.Get("/views", s.handleListViews)
		api.Post("/views", s.handleUpsertView)
		api.Delete("/views/{id}", s.handleDeleteView)

		// Bi-Directional Query Pre-Flight, AST Mutation, Arrow Execution, Histogram, Patterns, SSE Telemetry, & Kill
		api.Post("/query/preflight", s.handleQueryPreflight)
		api.Post("/query/mutate", s.handleQueryMutate)
		api.Post("/query/execute", s.handleQueryExecuteArrow)
		api.Post("/query/arrow", s.handleQueryExecuteArrow)
		api.Post("/query/histogram", s.handleQueryHistogram)
		api.Post("/query/patterns", s.handleQueryPatterns)
		api.Get("/query/{query_id}/events", s.handleQueryEventsSSE)
		api.Delete("/query/{query_id}", s.handleKillQuery)

		// Correlated Distributed & GenAI Trace Waterfall + Zero-Collector Service Topology
		api.Get("/traces", s.handleListTraces)
		api.Get("/traces/{trace_id}", s.handleGetTraceDetail)
		api.Get("/topology", s.handleGetTopology)

		// In-Database BubbleUp Differential Root-Cause Correlation
		api.Post("/bubbleup", s.handleBubbleUp)

		// ClickHouse Internals, FinOps & Governance Audit
		api.Get("/finops/snapshot", s.handleFinOpsSnapshot)
		api.Get("/audit", s.handleListAudit)

		// OTLP Sandbox Burst & Demo Re-Seed
		api.Post("/otlp/test-burst", s.handleOTLPTestBurst)
		api.Post("/seed", s.handleSeedWorkspace)

		// Guarded MCP Agent Tools Inspector
		api.Get("/mcp/tools", s.handleListMCPTools)
		api.Post("/mcp/call", s.handleCallMCPTool)
	})

	// Serve embedded single-binary React/Canvas SPA
	if s.cfg.EmbeddedUI != nil {
		s.mountSPA(r, s.cfg.EmbeddedUI)
	} else {
		r.Get("/*", func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(w, http.StatusOK, map[string]any{"service": "granule", "ui": "not_embedded"})
		})
	}

	return r
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	p, _ := s.cfg.AuthProvider.Authenticate(r)
	writeJSON(w, http.StatusOK, map[string]any{
		"status":         "ok",
		"edition":        s.cfg.Edition,
		"version":        s.cfg.Version,
		"policy_engine":  s.cfg.PolicyMutator.Name(),
		"uptime_seconds": int(time.Since(s.startedAt).Seconds()),
		"principal":      p,
	})
}

func (s *Server) handleListConnections(w http.ResponseWriter, r *http.Request) {
	list, err := s.cfg.Store.ListConnections(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	type connView struct {
		storage.ConnectionConfig
		Capabilities *storage.Capabilities `json:"capabilities,omitempty"`
		Connected    bool                  `json:"connected"`
		StatusError  string                `json:"status_error,omitempty"`
	}
	out := make([]connView, 0, len(list))
	for _, c := range list {
		// Mask secrets before returning to browser
		safe := c
		safe.Auth.Password = ""
		safe.Auth.Token = ""
		cv := connView{ConnectionConfig: safe}
		if conn, _, err := s.GetEngineConn(r.Context(), c.ID); err == nil {
			if caps, err := conn.Capabilities(r.Context()); err == nil {
				cv.Capabilities = &caps
				cv.Connected = true
			} else {
				cv.StatusError = err.Error()
			}
		} else {
			cv.StatusError = err.Error()
		}
		out = append(out, cv)
	}
	writeJSON(w, http.StatusOK, map[string]any{"connections": out})
}

func (s *Server) handleUpsertConnection(w http.ResponseWriter, r *http.Request) {
	var cfg storage.ConnectionConfig
	if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if cfg.ID == "" {
		cfg.ID = fmt.Sprintf("conn-%d", time.Now().Unix())
	}
	if cfg.Mode == "" {
		cfg.Mode = storage.ModeBYOCCluster
	}
	if cfg.Protocol == "" {
		cfg.Protocol = "native"
	}
	if err := s.cfg.Store.UpsertConnection(r.Context(), cfg); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	// Reset cached connection pool if updated
	s.connMu.Lock()
	if old, ok := s.conns[cfg.ID]; ok {
		_ = old.Close()
		delete(s.conns, cfg.ID)
	}
	s.connMu.Unlock()
	s.catalog.Invalidate(cfg.ID)

	writeJSON(w, http.StatusOK, map[string]any{"id": cfg.ID, "status": "saved"})
}

func (s *Server) handleTestConnection(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	conn, _, err := s.GetEngineConn(r.Context(), id)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	caps, err := conn.Capabilities(r.Context())
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "capabilities": caps})
}

func (s *Server) handleDeleteConnection(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	s.connMu.Lock()
	if old, ok := s.conns[id]; ok {
		_ = old.Close()
		delete(s.conns, id)
	}
	s.connMu.Unlock()
	if err := s.cfg.Store.DeleteConnection(r.Context(), id); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": id})
}

func (s *Server) handleListCatalogTables(w http.ResponseWriter, r *http.Request) {
	connID := r.URL.Query().Get("connection_id")
	dbFilter := r.URL.Query().Get("database")
	refresh := r.URL.Query().Get("refresh") == "true"

	conn, _, err := s.GetEngineConn(r.Context(), connID)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	if connID == "" {
		connID = s.cfg.DefaultConnID
	}
	tables, err := s.catalog.ListTables(r.Context(), connID, conn, dbFilter, refresh)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"tables": tables})
}

func (s *Server) handleDetectLens(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ConnectionID string `json:"connection_id"`
		Database     string `json:"database"`
		Table        string `json:"table"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if req.ConnectionID == "" {
		req.ConnectionID = s.cfg.DefaultConnID
	}
	conn, _, err := s.GetEngineConn(r.Context(), req.ConnectionID)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	phys, err := s.catalog.GetTable(r.Context(), req.ConnectionID, conn, req.Database, req.Table)
	if err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	detected := presets.DetectLens(req.ConnectionID, *phys)
	yamlStr, _ := detected.ToYAML()
	writeJSON(w, http.StatusOK, map[string]any{
		"lens":         detected,
		"yaml":         yamlStr,
		"capabilities": detected.Capabilities(),
		"physical":     phys,
	})
}

func (s *Server) handleListLenses(w http.ResponseWriter, r *http.Request) {
	connID := r.URL.Query().Get("connection_id")
	lenses, err := s.cfg.Store.ListLenses(r.Context(), connID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}

	type enrichedLens struct {
		semantic.DatasetLens
		Capabilities []string                   `json:"capabilities"`
		Physical     *storage.TablePhysicalMeta `json:"physical,omitempty"`
		Suggestions  []catalog.FieldSuggestion  `json:"suggestions,omitempty"`
		YAML         string                     `json:"yaml,omitempty"`
	}

	out := make([]enrichedLens, 0, len(lenses))
	for _, l := range lenses {
		el := enrichedLens{
			DatasetLens:  l,
			Capabilities: l.Capabilities(),
		}
		el.YAML, _ = l.ToYAML()
		if conn, _, err := s.GetEngineConn(r.Context(), l.ConnectionID); err == nil {
			if phys, err := s.catalog.GetTable(r.Context(), l.ConnectionID, conn, l.Database, l.Table); err == nil {
				el.Physical = phys
				el.Suggestions = catalog.RankFields(phys, &l)
			}
		}
		out = append(out, el)
	}
	writeJSON(w, http.StatusOK, map[string]any{"lenses": out})
}

func (s *Server) handleGetLens(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	lens, err := s.cfg.Store.GetLens(r.Context(), id)
	if err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	var phys *storage.TablePhysicalMeta
	var suggestions []catalog.FieldSuggestion
	if conn, _, err := s.GetEngineConn(r.Context(), lens.ConnectionID); err == nil {
		if p, err := s.catalog.GetTable(r.Context(), lens.ConnectionID, conn, lens.Database, lens.Table); err == nil {
			phys = p
			suggestions = catalog.RankFields(p, lens)
		}
	}
	yamlStr, _ := lens.ToYAML()
	writeJSON(w, http.StatusOK, map[string]any{
		"lens":         lens,
		"yaml":         yamlStr,
		"capabilities": lens.Capabilities(),
		"physical":     phys,
		"suggestions":  suggestions,
	})
}

func (s *Server) handleUpsertLens(w http.ResponseWriter, r *http.Request) {
	var lens semantic.DatasetLens
	if err := json.NewDecoder(r.Body).Decode(&lens); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if lens.ConnectionID == "" {
		lens.ConnectionID = s.cfg.DefaultConnID
	}
	if lens.ID == "" {
		lens.ID = strings.ToLower(fmt.Sprintf("%s-%s-%s", lens.ConnectionID, lens.Database, strings.ReplaceAll(lens.Table, "_", "-")))
	}
	if err := s.cfg.Store.UpsertLens(r.Context(), lens); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	yamlStr, _ := lens.ToYAML()
	writeJSON(w, http.StatusOK, map[string]any{"lens": lens, "yaml": yamlStr})
}

func (s *Server) handleExportLensYAML(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	lens, err := s.cfg.Store.GetLens(r.Context(), id)
	if err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	yml, err := lens.ToYAML()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	w.Header().Set("Content-Type", "application/x-yaml; charset=utf-8")
	_, _ = w.Write([]byte(yml))
}

func (s *Server) handleGetLensTimeBounds(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	lens, err := s.cfg.Store.GetLens(r.Context(), id)
	if err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	if lens.Fields.Timestamp == "" {
		writeJSON(w, http.StatusOK, map[string]any{"total_rows": 0})
		return
	}
	conn, _, err := s.GetEngineConn(r.Context(), lens.ConnectionID)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	tsCol := fmt.Sprintf("`%s`", strings.ReplaceAll(lens.Fields.Timestamp, "`", ""))
	sql := fmt.Sprintf(
		"SELECT toUInt64(count()) AS total_rows, toUnixTimestamp64Milli(toDateTime64(min(%s), 3)) AS min_ms, toUnixTimestamp64Milli(toDateTime64(max(%s), 3)) AS max_ms FROM `%s`.`%s`",
		tsCol, tsCol, lens.Database, lens.Table,
	)
	rows, _, err := conn.QueryJSONRows(r.Context(), storage.QueryExecutionRequest{
		SQL:    sql,
		Limits: storage.DefaultExecutionLimits(true),
	})
	if err != nil || len(rows) == 0 {
		writeJSON(w, http.StatusOK, map[string]any{"total_rows": 0})
		return
	}
	var total uint64
	if v, ok := rows[0]["total_rows"].(uint64); ok {
		total = v
	}
	minISO := ""
	maxISO := ""
	if minMs, ok := rows[0]["min_ms"].(int64); ok && minMs > 0 {
		minISO = time.UnixMilli(minMs).UTC().Format(time.RFC3339)
	}
	if maxMs, ok := rows[0]["max_ms"].(int64); ok && maxMs > 0 {
		maxISO = time.UnixMilli(maxMs).UTC().Format(time.RFC3339)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"total_rows": total,
		"min_time":   minISO,
		"max_time":   maxISO,
	})
}

func (s *Server) handleImportLensYAML(w http.ResponseWriter, r *http.Request) {
	var req struct {
		YAML string `json:"yaml"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	lens, err := semantic.FromYAML(req.YAML)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if lens.ConnectionID == "" {
		lens.ConnectionID = s.cfg.DefaultConnID
	}
	if lens.ID == "" {
		lens.ID = strings.ToLower(fmt.Sprintf("%s-%s-%s", lens.ConnectionID, lens.Database, strings.ReplaceAll(lens.Table, "_", "-")))
	}
	if err := s.cfg.Store.UpsertLens(r.Context(), *lens); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"lens": lens})
}

func (s *Server) handleLensToYAML(w http.ResponseWriter, r *http.Request) {
	var lens semantic.DatasetLens
	if err := json.NewDecoder(r.Body).Decode(&lens); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	yml, err := lens.ToYAML()
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"yaml": yml})
}

func (s *Server) handleLensFromYAML(w http.ResponseWriter, r *http.Request) {
	var req struct {
		YAML string `json:"yaml"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	lens, err := semantic.FromYAML(req.YAML)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"lens": lens})
}

func (s *Server) handleDeleteLens(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if err := s.cfg.Store.DeleteLens(r.Context(), id); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": id})
}

func (s *Server) handleListViews(w http.ResponseWriter, r *http.Request) {
	ds := r.URL.Query().Get("dataset_id")
	views, err := s.cfg.Store.ListSavedViews(r.Context(), ds)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"views": views})
}

func (s *Server) handleUpsertView(w http.ResponseWriter, r *http.Request) {
	var v controlstore.SavedView
	if err := json.NewDecoder(r.Body).Decode(&v); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if v.ID == "" {
		v.ID = fmt.Sprintf("view-%d", time.Now().UnixNano())
	}
	if err := s.cfg.Store.UpsertSavedView(r.Context(), v); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"view": v})
}

func (s *Server) handleDeleteView(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if err := s.cfg.Store.DeleteSavedView(r.Context(), id); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": id})
}

type queryAPIRequest struct {
	QueryID       string          `json:"query_id,omitempty"`
	DatasetID     string          `json:"dataset_id,omitempty"`
	ConnectionID  string          `json:"connection_id,omitempty"`
	Mode          ql.QueryMode    `json:"mode"`
	Query         string          `json:"query"`
	Chips         []ql.FilterChip `json:"chips,omitempty"`
	StartTime     string          `json:"start_time,omitempty"`
	EndTime       string          `json:"end_time,omitempty"`
	Lookback      string          `json:"lookback,omitempty"` // e.g. "15m", "1h", "6h", "24h", "7d"
	Limit         int             `json:"limit,omitempty"`
	AllowOverride bool            `json:"allow_override,omitempty"`
	SimEnterprise bool            `json:"sim_enterprise,omitempty"`
}

func (s *Server) resolveQueryContext(ctx context.Context, r *http.Request, qreq queryAPIRequest) (
	plugin.Principal,
	*semantic.DatasetLens,
	*storage.TablePhysicalMeta,
	storage.EngineConn,
	*storage.ConnectionConfig,
	ql.QueryInput,
	*guardrail.Engine,
	error,
) {
	principal, _ := s.cfg.AuthProvider.Authenticate(r)

	var lens *semantic.DatasetLens
	connID := qreq.ConnectionID
	if qreq.DatasetID != "" {
		l, err := s.cfg.Store.GetLens(ctx, qreq.DatasetID)
		if err != nil {
			return principal, nil, nil, nil, nil, ql.QueryInput{}, nil, err
		}
		lens = l
		if connID == "" {
			connID = lens.ConnectionID
		}
	}

	conn, cfg, err := s.GetEngineConn(ctx, connID)
	if err != nil {
		return principal, nil, nil, nil, nil, ql.QueryInput{}, nil, err
	}

	var phys *storage.TablePhysicalMeta
	if lens != nil {
		phys, _ = s.catalog.GetTable(ctx, cfg.ID, conn, lens.Database, lens.Table)
	}

	start, end := parseTimeWindow(qreq.StartTime, qreq.EndTime, qreq.Lookback)
	mode := qreq.Mode
	if mode == "" {
		mode = ql.ModePiped
	}
	input := ql.QueryInput{
		Mode:      mode,
		Query:     qreq.Query,
		Chips:     qreq.Chips,
		StartTime: start,
		EndTime:   end,
		Limit:     qreq.Limit,
	}

	grEngine := s.guardrail
	if qreq.SimEnterprise ||
		r.Header.Get("X-Granule-Sim-Role") != "" ||
		r.Header.Get("X-Granule-Sim-Tier") != "" ||
		r.Header.Get("X-Granule-Sim-Tenant") != "" {
		grEngine = s.simEE
	}

	return principal, lens, phys, conn, cfg, input, grEngine, nil
}

func (s *Server) handleQueryPreflight(w http.ResponseWriter, r *http.Request) {
	var qreq queryAPIRequest
	if err := json.NewDecoder(r.Body).Decode(&qreq); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}

	principal, lens, phys, conn, cfg, input, grEngine, err := s.resolveQueryContext(r.Context(), r, qreq)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}

	_, report, err := grEngine.CompileAndPreflight(r.Context(), principal, input, lens, phys, conn, cfg.ReadOnly)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func (s *Server) handleQueryMutate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Query        string `json:"query"`
		RemoveChipID string `json:"remove_chip_id,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if req.RemoveChipID != "" {
		next, err := ql.RemoveChipFromQuery(req.Query, req.RemoveChipID)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"query": next})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"query": req.Query})
}

func (s *Server) handleQueryExecuteArrow(w http.ResponseWriter, r *http.Request) {
	var qreq queryAPIRequest
	if err := json.NewDecoder(r.Body).Decode(&qreq); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}

	principal, lens, phys, conn, cfg, input, grEngine, err := s.resolveQueryContext(r.Context(), r, qreq)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}

	execReq, report, err := grEngine.CompileAndPreflight(r.Context(), principal, input, lens, phys, conn, cfg.ReadOnly)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}

	if qreq.QueryID != "" {
		execReq.QueryID = qreq.QueryID
	}

	// Cost blocks may be overridden in OSS; authorization blocks (read-only, RBAC) never can.
	overrideAllowed := qreq.AllowOverride && s.cfg.Edition != "ee" && !report.IsAuthorizationBlock()
	if report.Risk == guardrail.RiskBlocked && !overrideAllowed {
		_ = s.cfg.Store.RecordAudit(r.Context(), controlstore.AuditEntry{
			QueryID:        execReq.QueryID,
			ConnectionID:   cfg.ID,
			DatasetID:      qreq.DatasetID,
			PrincipalID:    principal.UserID,
			Team:           principal.Team,
			QueryMode:      string(input.Mode),
			InputQuery:     input.Query,
			CompiledSQL:    report.CompiledSQL,
			RiskLevel:      string(report.Risk),
			EstimatedBytes: report.EstimatedBytesToRead,
			Status:         "blocked",
		})
		status := http.StatusUnprocessableEntity
		if report.IsAuthorizationBlock() {
			status = http.StatusForbidden
		}
		msg := report.BlockReason
		if msg == "" {
			msg = "Query blocked by Granule guardrail"
		}
		writeJSON(w, status, map[string]any{
			"error":      msg,
			"block_kind": report.BlockKind,
			"preflight":  report,
		})
		return
	}

	start := time.Now()
	var finalEvent storage.ExecutionEvent

	arrowReader, err := conn.QueryArrowStream(r.Context(), *execReq, func(ev storage.ExecutionEvent) {
		finalEvent = ev
		s.publishEvent(execReq.QueryID, ev)
	})
	if err != nil {
		_ = s.cfg.Store.RecordAudit(r.Context(), controlstore.AuditEntry{
			QueryID:        execReq.QueryID,
			ConnectionID:   cfg.ID,
			DatasetID:      qreq.DatasetID,
			PrincipalID:    principal.UserID,
			Team:           principal.Team,
			QueryMode:      string(input.Mode),
			InputQuery:     input.Query,
			CompiledSQL:    report.CompiledSQL,
			RiskLevel:      string(report.Risk),
			EstimatedBytes: report.EstimatedBytesToRead,
			ElapsedMs:      time.Since(start).Milliseconds(),
			Status:         "error",
		})
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	defer arrowReader.Close()

	w.Header().Set("Content-Type", "application/vnd.apache.arrow.stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Granule-Query-Id", execReq.QueryID)
	w.Header().Set("X-Granule-Risk", string(report.Risk))
	w.Header().Set("X-Granule-Est-Bytes", strconv.FormatUint(report.EstimatedBytesToRead, 10))
	w.Header().Set("X-Granule-Granules", fmt.Sprintf("%d/%d", report.SelectedGranules, report.TotalGranules))
	if preBytes, mErr := json.Marshal(report); mErr == nil {
		preStr := string(preBytes)
		w.Header().Set("X-Granule-Preflight-Json", preStr)
		w.Header().Set("X-ChStudio-Preflight-Json", preStr)
	}
	w.Header().Set(
		"Access-Control-Expose-Headers",
		"X-Granule-Query-Id, X-Granule-Risk, X-Granule-Est-Bytes, X-Granule-Granules, X-Granule-Preflight-Json, X-ChStudio-Preflight-Json",
	)
	w.WriteHeader(http.StatusOK)

	_, copyErr := io.Copy(w, arrowReader)
	elapsedMs := time.Since(start).Milliseconds()

	actualBytes := finalEvent.BytesRead
	if actualBytes == 0 {
		actualBytes = report.EstimatedBytesToRead
	}
	status := "ok"
	if copyErr != nil {
		status = "error"
	}
	_ = s.cfg.Store.RecordAudit(context.Background(), controlstore.AuditEntry{
		QueryID:        execReq.QueryID,
		ConnectionID:   cfg.ID,
		DatasetID:      qreq.DatasetID,
		PrincipalID:    principal.UserID,
		Team:           principal.Team,
		QueryMode:      string(input.Mode),
		InputQuery:     input.Query,
		CompiledSQL:    report.CompiledSQL,
		RiskLevel:      string(report.Risk),
		EstimatedBytes: report.EstimatedBytesToRead,
		ActualBytes:    actualBytes,
		ResultRows:     finalEvent.ResultRows,
		ElapsedMs:      elapsedMs,
		Status:         status,
	})
}

func (s *Server) handleQueryHistogram(w http.ResponseWriter, r *http.Request) {
	var qreq queryAPIRequest
	if err := json.NewDecoder(r.Body).Decode(&qreq); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}

	principal, lens, phys, conn, cfg, input, grEngine, err := s.resolveQueryContext(r.Context(), r, qreq)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}

	execReq, report, err := grEngine.CompileAndPreflight(r.Context(), principal, input, lens, phys, conn, cfg.ReadOnly)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}

	if report.Risk == guardrail.RiskBlocked {
		status := http.StatusUnprocessableEntity
		if report.IsAuthorizationBlock() {
			status = http.StatusForbidden
		}
		writeJSON(w, status, map[string]any{"error": report.BlockReason, "block_kind": report.BlockKind, "rows": []any{}})
		return
	}

	if report.HistogramSQL == "" {
		writeJSON(w, http.StatusOK, map[string]any{"buckets": []any{}, "series": []string{}})
		return
	}

	histReq := *execReq
	histReq.QueryID = execReq.QueryID + "_hist"
	histReq.SQL = report.HistogramSQL

	rows, _, err := conn.QueryJSONRows(r.Context(), histReq)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"sql":  report.HistogramSQL,
		"rows": rows,
	})
}

func (s *Server) handleQueryPatterns(w http.ResponseWriter, r *http.Request) {
	var qreq queryAPIRequest
	if err := json.NewDecoder(r.Body).Decode(&qreq); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}

	principal, lens, phys, conn, _, input, _, err := s.resolveQueryContext(r.Context(), r, qreq)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if lens == nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("dataset_id is required for pattern clustering"))
		return
	}

	polMutator := s.activePolicyForRequest(r, qreq.SimEnterprise)
	pol, err := polMutator.EvaluatePolicy(r.Context(), principal, lens.ID, lens.Database, lens.Table)
	if err != nil {
		writeErr(w, http.StatusForbidden, err)
		return
	}

	res, err := patterns.Cluster(r.Context(), conn, lens, phys, patterns.Request{
		BaseQuery: input.Query,
		Policy:    pol,
		StartTime: input.StartTime,
		EndTime:   input.EndTime,
		Limit:     qreq.Limit,
	})
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleGetTopology(w http.ResponseWriter, r *http.Request) {
	lookback := r.URL.Query().Get("lookback")
	traceLens, conn, err := s.findLensByCapabilities(r.Context(), "trace_waterfall")
	if err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	start, end := parseTimeWindow("", "", lookback)
	graph, err := topology.Build(r.Context(), conn, traceLens, start, end)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, graph)
}

func (s *Server) handleQueryEventsSSE(w http.ResponseWriter, r *http.Request) {
	queryID := chi.URLParam(r, "query_id")
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch := s.subscribeEvents(queryID)
	defer s.unsubscribeEvents(queryID, ch)

	// Send latest snapshot immediately if execution already emitted an event
	s.evMu.Lock()
	last, hasLast := s.lastEvents[queryID]
	s.evMu.Unlock()
	if hasLast {
		b, _ := json.Marshal(last)
		_, _ = fmt.Fprintf(w, "data: %s\n\n", string(b))
		flusher.Flush()
		if last.Stage == "completed" || last.Stage == "error" {
			return
		}
	}

	timeout := time.NewTimer(60 * time.Second)
	defer timeout.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-timeout.C:
			return
		case ev := <-ch:
			b, _ := json.Marshal(ev)
			_, _ = fmt.Fprintf(w, "data: %s\n\n", string(b))
			flusher.Flush()
			if ev.Stage == "completed" || ev.Stage == "error" {
				return
			}
		}
	}
}

func (s *Server) handleKillQuery(w http.ResponseWriter, r *http.Request) {
	queryID := chi.URLParam(r, "query_id")
	connID := r.URL.Query().Get("connection_id")
	conn, _, err := s.GetEngineConn(r.Context(), connID)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	if err := conn.KillQuery(r.Context(), queryID); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"killed": queryID})
}

func (s *Server) handleListTraces(w http.ResponseWriter, r *http.Request) {
	lookback := r.URL.Query().Get("lookback")
	serviceFilter := r.URL.Query().Get("service")
	onlyErrors := r.URL.Query().Get("errors_only") == "true"
	onlyAI := r.URL.Query().Get("ai_only") == "true"

	traceLens, conn, err := s.findLensByCapabilities(r.Context(), "trace_waterfall")
	if err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}

	start, end := parseTimeWindow("", "", lookback)
	fullTable := fmt.Sprintf("`%s`.`%s`", traceLens.Database, traceLens.Table)
	tsCol := traceLens.Fields.Timestamp
	traceCol := traceLens.Fields.TraceID
	parentCol := traceLens.Fields.ParentSpanID
	svcCol := traceLens.Fields.Service
	nameCol := traceLens.Fields.Body
	statusCol := traceLens.Fields.Severity

	durExpr := "0.0"
	if traceLens.Fields.DurationMs != "" {
		durExpr = fmt.Sprintf("_sp.`%s`", traceLens.Fields.DurationMs)
	} else if traceLens.Fields.DurationNs != "" {
		durExpr = fmt.Sprintf("(_sp.`%s` / 1e6)", traceLens.Fields.DurationNs)
	}

	rootSvcExpr := "''"
	if svcCol != "" {
		if parentCol != "" {
			rootSvcExpr = fmt.Sprintf("argMinIf(_sp.`%s`, _sp.`%s`, _sp.`%s` = '')", svcCol, tsCol, parentCol)
		} else {
			rootSvcExpr = fmt.Sprintf("argMin(_sp.`%s`, _sp.`%s`)", svcCol, tsCol)
		}
	}
	rootNameExpr := "''"
	if nameCol != "" {
		if parentCol != "" {
			rootNameExpr = fmt.Sprintf("argMinIf(_sp.`%s`, _sp.`%s`, _sp.`%s` = '')", nameCol, tsCol, parentCol)
		} else {
			rootNameExpr = fmt.Sprintf("argMin(_sp.`%s`, _sp.`%s`)", nameCol, tsCol)
		}
	}
	errSpansExpr := "toUInt64(0)"
	if statusCol != "" {
		errSpansExpr = fmt.Sprintf("toUInt64(countIf(positionCaseInsensitive(toString(_sp.`%s`), 'ERROR') > 0))", statusCol)
	}
	servicesArrExpr := "CAST([] AS Array(String))"
	if svcCol != "" {
		servicesArrExpr = fmt.Sprintf("groupUniqArray(_sp.`%s`)", svcCol)
	}

	// Resolve Map/JSON attribute bag for GenAI model & token rollup dynamically from the lens
	aiModelExpr := "''"
	aiTokensExpr := "toUInt64(0)"
	for _, bag := range traceLens.AttributeBags {
		if bag.Column == "resource" || bag.Column == "ResourceAttributes" {
			continue
		}
		col := fmt.Sprintf("_sp.`%s`", bag.Column)
		if bag.Storage == semantic.StorageMapString {
			aiModelExpr = fmt.Sprintf("anyIf(%s['gen_ai.request.model'], %s['gen_ai.request.model'] != '')", col, col)
			aiTokensExpr = fmt.Sprintf("sum(toUInt64OrZero(%s['gen_ai.usage.input_tokens']) + toUInt64OrZero(%s['gen_ai.usage.output_tokens']))", col, col)
			break
		} else if bag.Storage == semantic.StorageNativeJSON {
			mRef := fmt.Sprintf("ifNull(toString(%s.gen_ai.request.model), '')", col)
			inRef := fmt.Sprintf("toUInt64OrZero(ifNull(toString(%s.gen_ai.usage.input_tokens), '0'))", col)
			outRef := fmt.Sprintf("toUInt64OrZero(ifNull(toString(%s.gen_ai.usage.output_tokens), '0'))", col)
			aiModelExpr = fmt.Sprintf("anyIf(%s, %s != '')", mRef, mRef)
			aiTokensExpr = fmt.Sprintf("sum(%s + %s)", inRef, outRef)
			break
		}
	}

	var having []string
	if serviceFilter != "" {
		having = append(having, fmt.Sprintf("has(services, '%s')", strings.ReplaceAll(serviceFilter, "'", "")))
	}
	if onlyErrors {
		having = append(having, "error_spans > 0")
	}
	if onlyAI {
		having = append(having, "ai_model != ''")
	}
	havingSQL := ""
	if len(having) > 0 {
		havingSQL = "HAVING " + strings.Join(having, " AND ")
	}

	// Qualify every physical column via `_sp.` so SELECT aliases (like `AS start_time`) never shadow WHERE predicates in ClickHouse!
	sql := fmt.Sprintf(`
		SELECT
			_sp.`+"`%s`"+` AS trace_id,
			min(_sp.`+"`%s`"+`) AS start_time,
			%s AS root_service,
			%s AS root_span_name,
			max(%s) AS duration_ms,
			toUInt64(count()) AS span_count,
			%s AS error_spans,
			%s AS services,
			%s AS ai_model,
			%s AS ai_tokens
		FROM %s AS _sp
		WHERE _sp.`+"`%s`"+` >= toDateTime64('%s', 3) AND _sp.`+"`%s`"+` <= toDateTime64('%s', 3)
		GROUP BY trace_id
		%s
		ORDER BY start_time DESC
		LIMIT 120
	`,
		traceCol, tsCol,
		rootSvcExpr,
		rootNameExpr,
		durExpr, errSpansExpr, servicesArrExpr,
		aiModelExpr, aiTokensExpr,
		fullTable,
		tsCol, start.UTC().Format("2006-01-02 15:04:05.000"),
		tsCol, end.UTC().Format("2006-01-02 15:04:05.000"),
		havingSQL,
	)

	rows, _, err := conn.QueryJSONRows(r.Context(), storage.QueryExecutionRequest{
		SQL:    sql,
		Limits: storage.DefaultExecutionLimits(true),
	})
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if rows == nil {
		rows = make([]map[string]any, 0)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"lens_id": traceLens.ID,
		"traces":  rows,
	})
}

func (s *Server) handleGetTraceDetail(w http.ResponseWriter, r *http.Request) {
	traceID := strings.ReplaceAll(chi.URLParam(r, "trace_id"), "'", "")
	principal, _ := s.cfg.AuthProvider.Authenticate(r)
	polMutator := s.activePolicyForRequest(r, false)

	traceLens, conn, err := s.findLensByCapabilities(r.Context(), "trace_waterfall")
	if err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}

	buildGovernedSelect := func(l semantic.DatasetLens, phys *storage.TablePhysicalMeta, orderCol string, limit int) string {
		pol, _ := polMutator.EvaluatePolicy(r.Context(), principal, l.ID, l.Database, l.Table)
		redacted := make(map[string]bool, len(pol.RedactedColumns))
		for _, rc := range pol.RedactedColumns {
			redacted[strings.ToLower(rc)] = true
		}

		projCols := "*"
		if phys != nil && len(phys.Columns) > 0 {
			var cols []string
			for _, c := range phys.Columns {
				if redacted[strings.ToLower(c.Name)] {
					if strings.Contains(strings.ToLower(c.Name), "email") {
						cols = append(cols, fmt.Sprintf("'[REDACTED_EMAIL]' AS `%s`", c.Name))
					} else {
						cols = append(cols, fmt.Sprintf("'[REDACTED]' AS `%s`", c.Name))
					}
				} else if c.IsJSON {
					cols = append(cols, fmt.Sprintf("toJSONString(`%s`) AS `%s`", c.Name, c.Name))
				} else {
					cols = append(cols, fmt.Sprintf("`%s`", c.Name))
				}
			}
			projCols = strings.Join(cols, ", ")
		}

		wherePreds := []string{fmt.Sprintf("`%s` = '%s'", l.Fields.TraceID, traceID)}
		for _, mp := range pol.MandatoryPredicates {
			col := fmt.Sprintf("`%s`", strings.ReplaceAll(mp.Field, "`", ""))
			if mp.Operator == "in" && len(mp.Values) > 0 {
				var vs []string
				for _, v := range mp.Values {
					vs = append(vs, "'"+strings.ReplaceAll(v, "'", "\\'")+"'")
				}
				wherePreds = append(wherePreds, fmt.Sprintf("%s IN (%s)", col, strings.Join(vs, ", ")))
			} else {
				wherePreds = append(wherePreds, fmt.Sprintf("%s = '%s'", col, strings.ReplaceAll(mp.Value, "'", "\\'")))
			}
		}

		orderClause := ""
		if orderCol != "" {
			orderClause = fmt.Sprintf(" ORDER BY `%s` ASC", orderCol)
		}
		return fmt.Sprintf(
			"SELECT %s FROM `%s`.`%s` WHERE %s%s LIMIT %d",
			projCols, l.Database, l.Table, strings.Join(wherePreds, " AND "), orderClause, limit,
		)
	}

	tracePhys, _ := s.catalog.GetTable(r.Context(), traceLens.ConnectionID, conn, traceLens.Database, traceLens.Table)
	spansSQL := buildGovernedSelect(*traceLens, tracePhys, traceLens.Fields.Timestamp, 1000)
	spans, _, err := conn.QueryJSONRows(r.Context(), storage.QueryExecutionRequest{
		SQL:    spansSQL,
		Limits: storage.DefaultExecutionLimits(true),
	})
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if spans == nil {
		spans = make([]map[string]any, 0)
	}

	// Cross-correlate logs, GenAI agent runs, & brownfield wide-event business tables sharing this TraceID / cart_trace_id!
	allLenses, _ := s.cfg.Store.ListLenses(r.Context(), traceLens.ConnectionID)
	correlatedLogs := make([]map[string]any, 0)
	genaiRuns := make([]map[string]any, 0)
	correlatedBusinessEvents := make([]map[string]any, 0)

	for _, l := range allLenses {
		if l.ID == traceLens.ID || l.Fields.TraceID == "" || l.Database == "system" {
			continue
		}
		phys, _ := s.catalog.GetTable(r.Context(), l.ConnectionID, conn, l.Database, l.Table)
		corrSQL := buildGovernedSelect(l, phys, l.Fields.Timestamp, 100)
		rows, _, err := conn.QueryJSONRows(r.Context(), storage.QueryExecutionRequest{
			SQL:    corrSQL,
			Limits: storage.DefaultExecutionLimits(true),
		})
		if err != nil || len(rows) == 0 {
			continue
		}
		switch l.Kind {
		case semantic.SignalLogs:
			correlatedLogs = append(correlatedLogs, rows...)
		case semantic.SignalAITraces:
			for _, row := range rows {
				row["_dataset_name"] = l.Name
				row["_dataset_id"] = l.ID
				genaiRuns = append(genaiRuns, row)
			}
		default:
			for _, row := range rows {
				row["_dataset_name"] = l.Name
				row["_dataset_id"] = l.ID
				correlatedBusinessEvents = append(correlatedBusinessEvents, row)
			}
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"trace_id":        traceID,
		"spans":           spans,
		"correlated_logs": correlatedLogs,
		"genai_runs":      genaiRuns,
		"business_events": correlatedBusinessEvents,
	})
}

func (s *Server) handleBubbleUp(w http.ResponseWriter, r *http.Request) {
	var req struct {
		DatasetID        string `json:"dataset_id"`
		AnomalyPredicate string `json:"anomaly_predicate"`
		SpikeStart       string `json:"spike_start,omitempty"`
		SpikeEnd         string `json:"spike_end,omitempty"`
		Lookback         string `json:"lookback,omitempty"`
		StartTime        string `json:"start_time,omitempty"`
		EndTime          string `json:"end_time,omitempty"`
		SimEnterprise    bool   `json:"sim_enterprise,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	principal, _ := s.cfg.AuthProvider.Authenticate(r)
	lens, err := s.cfg.Store.GetLens(r.Context(), req.DatasetID)
	if err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	conn, _, err := s.GetEngineConn(r.Context(), lens.ConnectionID)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	phys, err := s.catalog.GetTable(r.Context(), lens.ConnectionID, conn, lens.Database, lens.Table)
	if err != nil {
		writeErr(w, http.StatusNotFound, err)
		return
	}

	polMutator := s.activePolicyForRequest(r, req.SimEnterprise)
	pol, err := polMutator.EvaluatePolicy(r.Context(), principal, lens.ID, lens.Database, lens.Table)
	if err != nil {
		writeErr(w, http.StatusForbidden, err)
		return
	}

	start, end := parseTimeWindow(req.StartTime, req.EndTime, req.Lookback)
	var spikeStart, spikeEnd time.Time
	if req.SpikeStart != "" {
		if t, pErr := time.Parse(time.RFC3339, req.SpikeStart); pErr == nil {
			spikeStart = t.UTC()
		} else if t2, pErr2 := time.Parse(time.RFC3339Nano, req.SpikeStart); pErr2 == nil {
			spikeStart = t2.UTC()
		}
	}
	if req.SpikeEnd != "" {
		if t, pErr := time.Parse(time.RFC3339, req.SpikeEnd); pErr == nil {
			spikeEnd = t.UTC()
		} else if t2, pErr2 := time.Parse(time.RFC3339Nano, req.SpikeEnd); pErr2 == nil {
			spikeEnd = t2.UTC()
		}
	}

	res, err := bubbleup.Analyze(r.Context(), conn, lens, phys, bubbleup.Request{
		DatasetID:        req.DatasetID,
		AnomalyPredicate: req.AnomalyPredicate,
		SpikeStart:       spikeStart,
		SpikeEnd:         spikeEnd,
		Policy:           pol,
		StartTime:        start,
		EndTime:          end,
	})
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleFinOpsSnapshot(w http.ResponseWriter, r *http.Request) {
	connID := r.URL.Query().Get("connection_id")
	dbFilter := r.URL.Query().Get("database")
	conn, _, err := s.GetEngineConn(r.Context(), connID)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}

	var snap *finops.Snapshot
	var pkMissHeatmap any
	var verifiedRecs any

	if s.cfg.FinOpsEnhancer != nil {
		snap, pkMissHeatmap, verifiedRecs, err = s.cfg.FinOpsEnhancer(r.Context(), conn, dbFilter)
	} else {
		snap, err = finops.InspectCluster(r.Context(), conn, dbFilter)
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}

	audits, _ := s.cfg.Store.ListAudit(r.Context(), 30)
	if audits == nil {
		audits = make([]controlstore.AuditEntry, 0)
	}

	// Merge optional PK-Miss Heatmap & EXPLAIN-validated DDL into the snapshot JSON object
	var snapMap map[string]any
	if rawSnap, mErr := json.Marshal(snap); mErr == nil {
		_ = json.Unmarshal(rawSnap, &snapMap)
	}
	if snapMap == nil {
		snapMap = map[string]any{}
	}
	if pkMissHeatmap != nil {
		snapMap["pk_miss_heatmap"] = pkMissHeatmap
	}
	if verifiedRecs != nil {
		snapMap["verified_recommendations"] = verifiedRecs
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"snapshot":                 snapMap,
		"pk_miss_heatmap":          pkMissHeatmap,
		"verified_recommendations": verifiedRecs,
		"audits":                   audits,
	})
}

func (s *Server) handleListAudit(w http.ResponseWriter, r *http.Request) {
	audits, err := s.cfg.Store.ListAudit(r.Context(), 50)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"audits": audits})
}

func (s *Server) handleOTLPTestBurst(w http.ResponseWriter, r *http.Request) {
	traceID, spans, logs, err := s.otlp.EmitLiveBurst(r.Context())
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"trace_id":       traceID,
		"ingested_spans": spans,
		"ingested_logs":  logs,
	})
}

func (s *Server) handleSeedWorkspace(w http.ResponseWriter, r *http.Request) {
	wConn, db, err := s.resolveWritableConn(r.Context())
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	connID := s.cfg.DefaultConnID
	if connID == "" {
		connID = "default"
	}
	sum, err := seed.EnsureDemoWorkspace(r.Context(), connID, wConn, s.cfg.Store, db, true)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	s.catalog.Invalidate(connID)
	writeJSON(w, http.StatusOK, sum)
}

func (s *Server) handleListMCPTools(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"tools": s.mcp.Descriptors()})
}

func (s *Server) handleCallMCPTool(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	principal, _ := s.cfg.AuthProvider.Authenticate(r)
	res, err := s.mcp.CallToolDirect(r.Context(), principal, req.Name, req.Arguments)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"tool": req.Name, "result": res})
}

func traceLensPriority(l *semantic.DatasetLens) int {
	if (l.Kind == semantic.SignalTraces || l.Kind == semantic.SignalAITraces) && l.Fields.ParentSpanID != "" {
		return 3
	}
	if l.Kind == semantic.SignalTraces {
		return 2
	}
	if l.Kind == semantic.SignalAITraces {
		return 1
	}
	return 0
}

func (s *Server) findLensByCapabilities(ctx context.Context, requiredCap string) (*semantic.DatasetLens, storage.EngineConn, error) {
	lenses, err := s.cfg.Store.ListLenses(ctx, "")
	if err != nil {
		return nil, nil, err
	}
	sort.SliceStable(lenses, func(i, j int) bool {
		return traceLensPriority(&lenses[i]) > traceLensPriority(&lenses[j])
	})
	for i := range lenses {
		for _, capName := range lenses[i].Capabilities() {
			if capName == requiredCap {
				conn, _, err := s.GetEngineConn(ctx, lenses[i].ConnectionID)
				if err != nil {
					continue
				}
				return &lenses[i], conn, nil
			}
		}
	}
	return nil, nil, fmt.Errorf("no Dataset Lens mapped with capability %q", requiredCap)
}

func (s *Server) publishEvent(queryID string, ev storage.ExecutionEvent) {
	if queryID == "" {
		return
	}
	s.evMu.Lock()
	s.lastEvents[queryID] = ev
	subs := append([]chan storage.ExecutionEvent{}, s.subscribers[queryID]...)
	s.evMu.Unlock()

	for _, ch := range subs {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (s *Server) subscribeEvents(queryID string) chan storage.ExecutionEvent {
	ch := make(chan storage.ExecutionEvent, 16)
	s.evMu.Lock()
	s.subscribers[queryID] = append(s.subscribers[queryID], ch)
	s.evMu.Unlock()
	return ch
}

func (s *Server) unsubscribeEvents(queryID string, target chan storage.ExecutionEvent) {
	s.evMu.Lock()
	defer s.evMu.Unlock()
	list := s.subscribers[queryID]
	for i, ch := range list {
		if ch == target {
			s.subscribers[queryID] = append(list[:i], list[i+1:]...)
			break
		}
	}
}

func (s *Server) mountSPA(r chi.Router, assets fs.FS) {
	fileServer := http.FileServer(http.FS(assets))
	r.Get("/*", func(w http.ResponseWriter, req *http.Request) {
		path := strings.TrimPrefix(req.URL.Path, "/")
		if path == "" {
			path = "index.html"
		}
		if f, err := assets.Open(path); err == nil {
			_ = f.Close()
			fileServer.ServeHTTP(w, req)
			return
		}
		// SPA fallback to index.html
		indexBytes, err := fs.ReadFile(assets, "index.html")
		if err != nil {
			http.NotFound(w, req)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(indexBytes)
	})
}

func parseTimeWindow(startStr, endStr, lookback string) (time.Time, time.Time) {
	now := time.Now().UTC()
	if startStr != "" && endStr != "" {
		st, err1 := time.Parse(time.RFC3339, startStr)
		et, err2 := time.Parse(time.RFC3339, endStr)
		if err1 == nil && err2 == nil && et.After(st) {
			return st.UTC(), et.UTC()
		}
	}
	dur := 6 * time.Hour
	switch strings.ToLower(strings.TrimSpace(lookback)) {
	case "15m":
		dur = 15 * time.Minute
	case "1h":
		dur = 1 * time.Hour
	case "6h":
		dur = 6 * time.Hour
	case "24h", "1d":
		dur = 24 * time.Hour
	case "7d", "168h":
		dur = 7 * 24 * time.Hour
	}
	return now.Add(-dur), now
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Granule-Sim-Team, X-Granule-Sim-Tenant, X-Granule-Sim-Role, X-Granule-Sim-Tier")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeErr(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]any{"error": err.Error()})
}
