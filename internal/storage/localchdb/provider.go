//go:build !nochdb

package localchdb

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/chdb-io/chdb-go/v2/chdb"

	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage/byoc"
)

var (
	singletonMu       sync.Mutex
	singletonDataPath string
)

// Provider manages the local developer sandbox mode (ModeLocalChDB).
// In local mode, workspaces share a single managed local directory (~/.granule/chdb)
// and isolate workloads via logical ClickHouse DATABASE namespaces, attaching either
// to an in-process embedded chDB session (`Protocol: "chdb"`) or seamlessly delegating
// to a local ClickHouse daemon (`127.0.0.1:9000` / `127.0.0.1:19000`) when network endpoints are configured.
type Provider struct {
	mu         sync.Mutex
	dataPath   string
	delegate   *byoc.Provider
	sessions   map[*chdbEngineConn]struct{}
	openedChDB bool
}

func defaultSingletonPath() (string, error) {
	singletonMu.Lock()
	defer singletonMu.Unlock()

	if singletonDataPath != "" {
		return singletonDataPath, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		home = "."
	}
	p := filepath.Join(home, ".granule", "chdb")
	if err := os.MkdirAll(p, 0o755); err != nil {
		return "", fmt.Errorf("init local chdb workspace %s: %w", p, err)
	}
	singletonDataPath = p
	return p, nil
}

func NewProvider(dataPath string) (*Provider, error) {
	if dataPath == "" {
		var err error
		dataPath, err = defaultSingletonPath()
		if err != nil {
			return nil, err
		}
	} else {
		if err := os.MkdirAll(dataPath, 0o755); err != nil {
			return nil, fmt.Errorf("init local chdb workspace %s: %w", dataPath, err)
		}
		singletonMu.Lock()
		if singletonDataPath == "" {
			singletonDataPath = dataPath
		}
		singletonMu.Unlock()
	}

	return &Provider{
		dataPath: dataPath,
		delegate: byoc.NewProviderWithMode(storage.ModeLocalChDB),
		sessions: make(map[*chdbEngineConn]struct{}),
	}, nil
}

func (p *Provider) Mode() storage.DeploymentMode {
	return storage.ModeLocalChDB
}

func (p *Provider) DataPath() string {
	return p.dataPath
}

func hasNetworkEndpoint(endpoints []string) bool {
	for _, raw := range endpoints {
		ep := strings.TrimSpace(raw)
		if ep == "" || strings.EqualFold(ep, "chdb") {
			continue
		}
		if strings.HasPrefix(ep, "http://") || strings.HasPrefix(ep, "https://") || strings.HasPrefix(ep, "clickhouse://") {
			return true
		}
		if host, port, err := net.SplitHostPort(ep); err == nil && host != "" && port != "" {
			if _, pErr := strconv.Atoi(port); pErr == nil {
				return true
			}
		}
	}
	return false
}

func (p *Provider) Open(ctx context.Context, cfg storage.ConnectionConfig) (storage.EngineConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	localCfg := cfg
	localCfg.Mode = storage.ModeLocalChDB
	localCfg.ReadOnly = false // Local sandbox permits OTLP ingest and fixture seeding

	// When Protocol is explicitly "chdb" and no network host:port overrides it,
	// open an embedded in-process chdb-go/v2 Session sharing the singleton data path.
	if strings.EqualFold(localCfg.Protocol, "chdb") && !hasNetworkEndpoint(localCfg.Endpoints) {
		return p.openEmbeddedSessionLocked(localCfg)
	}

	// If network endpoints are provided with Protocol == "chdb", try embedded chdb first
	// unless network host:port was explicitly requested.
	if strings.EqualFold(localCfg.Protocol, "chdb") && len(localCfg.Endpoints) == 0 {
		return p.openEmbeddedSessionLocked(localCfg)
	}

	// Network host:port delegation path (e.g. `granule dev --clickhouse-addr 127.0.0.1:19000`).
	if len(localCfg.Endpoints) == 0 {
		localCfg.Endpoints = []string{"127.0.0.1:9000"}
	}
	if localCfg.Protocol == "" || strings.EqualFold(localCfg.Protocol, "chdb") {
		localCfg.Protocol = "native"
	}

	conn, err := p.delegate.Open(ctx, localCfg)
	if err != nil && localCfg.Database != "" && localCfg.Database != "default" && strings.Contains(err.Error(), "does not exist") {
		bootCfg := localCfg
		bootCfg.Database = "default"
		if bootConn, bErr := p.delegate.Open(ctx, bootCfg); bErr == nil {
			if w, ok := bootConn.(storage.WritableEngineConn); ok {
				_ = w.ExecDDL(ctx, fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", sanitizeIdent(localCfg.Database)))
			}
			_ = bootConn.Close()
			return p.delegate.Open(ctx, localCfg)
		}
	}
	return conn, err
}

func (p *Provider) openEmbeddedSessionLocked(cfg storage.ConnectionConfig) (storage.EngineConn, error) {
	sessionPath := p.dataPath
	// chDB permits one physical data directory per process; if an embedded session is already active,
	// pass "" so chdb.NewSession attaches to the active singleton directory cleanly.
	if chdb.ActiveSessionRefs() > 0 {
		sessionPath = ""
	}

	sess, err := chdb.NewSession(sessionPath)
	if err != nil {
		return nil, fmt.Errorf("open embedded chdb session (%s): %w", p.dataPath, err)
	}

	p.openedChDB = true
	ec := &chdbEngineConn{
		provider: p,
		cfg:      cfg,
		session:  sess,
		cancels:  make(map[string]context.CancelFunc),
	}

	dbName := strings.TrimSpace(cfg.Database)
	if dbName != "" && dbName != "default" {
		if err := ec.ExecDDL(context.Background(), fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", sanitizeIdent(dbName))); err != nil {
			sess.Close()
			return nil, fmt.Errorf("init embedded chdb database %q: %w", dbName, err)
		}
		if err := ec.ExecDDL(context.Background(), fmt.Sprintf("USE `%s`", sanitizeIdent(dbName))); err != nil {
			sess.Close()
			return nil, fmt.Errorf("select embedded chdb database %q: %w", dbName, err)
		}
	}

	p.sessions[ec] = struct{}{}
	return ec, nil
}

func (p *Provider) unregisterSession(c *chdbEngineConn) {
	p.mu.Lock()
	delete(p.sessions, c)
	p.mu.Unlock()
}

func (p *Provider) Close() error {
	p.mu.Lock()
	openSessions := make([]*chdbEngineConn, 0, len(p.sessions))
	for s := range p.sessions {
		openSessions = append(openSessions, s)
	}
	p.sessions = make(map[*chdbEngineConn]struct{})
	hadChDB := p.openedChDB
	p.openedChDB = false
	p.mu.Unlock()

	for _, s := range openSessions {
		s.closeSessionOnly()
	}

	var chdbErr error
	if hadChDB && chdb.ActiveSessionRefs() == 0 {
		chdbErr = chdb.Shutdown()
	}
	delErr := p.delegate.Close()
	if chdbErr != nil {
		return chdbErr
	}
	return delErr
}

func sanitizeIdent(ident string) string {
	return strings.ReplaceAll(ident, "`", "")
}

// chdbEngineConn wraps an in-process *chdb.Session as a full storage.WritableEngineConn.
type chdbEngineConn struct {
	provider *Provider
	cfg      storage.ConnectionConfig
	session  *chdb.Session

	mu         sync.Mutex
	closed     bool
	cachedCaps *storage.Capabilities
	cancels    map[string]context.CancelFunc
}

func (c *chdbEngineConn) execFormat(queryStr, format string) ([]byte, uint64, uint64, error) {
	res, err := c.session.Query(queryStr, format)
	if res != nil {
		defer res.Free()
	}
	if err != nil {
		return nil, 0, 0, err
	}
	if res == nil {
		return nil, 0, 0, nil
	}
	if rErr := res.Error(); rErr != nil {
		return nil, 0, 0, rErr
	}
	raw := res.Buf()
	copied := make([]byte, len(raw))
	copy(copied, raw)
	return copied, res.RowsRead(), res.BytesRead(), nil
}

func (c *chdbEngineConn) Ping(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, _, _, err := c.execFormat("SELECT 1", "TabSeparated")
	return err
}

func (c *chdbEngineConn) Capabilities(ctx context.Context) (storage.Capabilities, error) {
	if err := ctx.Err(); err != nil {
		return storage.Capabilities{}, err
	}
	c.mu.Lock()
	if c.cachedCaps != nil {
		caps := *c.cachedCaps
		c.mu.Unlock()
		return caps, nil
	}
	c.mu.Unlock()

	verBytes, _, _, err := c.execFormat("SELECT version()", "TabSeparated")
	if err != nil {
		return storage.Capabilities{}, fmt.Errorf("chdb select version: %w", err)
	}
	jsonBytes, _, _, _ := c.execFormat("SELECT count() FROM system.data_type_families WHERE lower(name) = 'json'", "TabSeparated")
	tsBytes, _, _, _ := c.execFormat("SELECT count() FROM system.table_engines WHERE name = 'TimeSeries'", "TabSeparated")

	hasJSON, _ := strconv.ParseUint(strings.TrimSpace(string(jsonBytes)), 10, 64)
	hasTS, _ := strconv.ParseUint(strings.TrimSpace(string(tsBytes)), 10, 64)

	caps := storage.Capabilities{
		Mode:                 storage.ModeLocalChDB,
		ServerVersion:        strings.TrimSpace(string(verBytes)),
		SupportsNativeJSON:   hasJSON > 0,
		SupportsTimeSeries:   hasTS > 0,
		SupportsProgressPush: false,
		AllowTelemetryIngest: true,
	}

	c.mu.Lock()
	c.cachedCaps = &caps
	c.mu.Unlock()
	return caps, nil
}

func (c *chdbEngineConn) IntrospectCatalog(ctx context.Context, dbFilter string) ([]storage.TablePhysicalMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	whereTables := "WHERE t.database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')"
	whereCols := "WHERE database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')"
	if dbFilter != "" && dbFilter != "*" {
		escaped := strings.ReplaceAll(dbFilter, "'", "''")
		whereTables = fmt.Sprintf("WHERE t.database = '%s'", escaped)
		whereCols = fmt.Sprintf("WHERE database = '%s'", escaped)
	}

	tablesSQL := fmt.Sprintf(`
		SELECT
			t.database AS database,
			t.name AS name,
			t.engine AS engine,
			coalesce(t.partition_key, '') AS partition_key,
			coalesce(t.sorting_key, '') AS sorting_key,
			coalesce(t.primary_key, '') AS primary_key,
			toUInt64(coalesce(p.rows, t.total_rows, 0)) AS total_rows,
			toUInt64(coalesce(p.bytes_on_disk, t.total_bytes, 0)) AS total_bytes,
			toUInt64(coalesce(p.uncompressed_bytes, 0)) AS uncompressed_bytes,
			toUInt64(coalesce(p.marks, 0)) AS total_marks,
			toUInt64(coalesce(p.active_parts, 0)) AS active_parts
		FROM system.tables AS t
		LEFT JOIN (
			SELECT
				database,
				table,
				sum(rows) AS rows,
				sum(bytes_on_disk) AS bytes_on_disk,
				sum(data_uncompressed_bytes) AS uncompressed_bytes,
				sum(marks) AS marks,
				count() AS active_parts
			FROM system.parts
			WHERE active = 1
			GROUP BY database, table
		) AS p ON t.database = p.database AND t.name = p.table
		%s
		ORDER BY total_rows DESC, t.database ASC, t.name ASC
		LIMIT 250
	`, whereTables)

	tblPayload, _, _, err := c.execFormat(tablesSQL, "JSONEachRow")
	if err != nil {
		return nil, fmt.Errorf("chdb introspect system.tables: %w", err)
	}

	tableMap := make(map[string]*storage.TablePhysicalMeta)
	var orderedKeys []string

	type tableRowJSON struct {
		Database          string `json:"database"`
		Name              string `json:"name"`
		Engine            string `json:"engine"`
		PartitionKey      string `json:"partition_key"`
		SortingKey        string `json:"sorting_key"`
		PrimaryKey        string `json:"primary_key"`
		TotalRows         uint64 `json:"total_rows,string"`
		TotalBytes        uint64 `json:"total_bytes,string"`
		UncompressedBytes uint64 `json:"uncompressed_bytes,string"`
		TotalMarks        uint64 `json:"total_marks,string"`
		ActiveParts       uint64 `json:"active_parts,string"`
	}

	for _, line := range strings.Split(strings.TrimSpace(string(tblPayload)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var tr tableRowJSON
		if uErr := json.Unmarshal([]byte(line), &tr); uErr != nil {
			// Fallback if chDB serializes UInt64 as JSON numbers instead of strings
			var rawMap map[string]any
			if mErr := json.Unmarshal([]byte(line), &rawMap); mErr != nil {
				return nil, mErr
			}
			tr.Database, _ = rawMap["database"].(string)
			tr.Name, _ = rawMap["name"].(string)
			tr.Engine, _ = rawMap["engine"].(string)
			tr.PartitionKey, _ = rawMap["partition_key"].(string)
			tr.SortingKey, _ = rawMap["sorting_key"].(string)
			tr.PrimaryKey, _ = rawMap["primary_key"].(string)
			tr.TotalRows = anyToUint64(rawMap["total_rows"])
			tr.TotalBytes = anyToUint64(rawMap["total_bytes"])
			tr.UncompressedBytes = anyToUint64(rawMap["uncompressed_bytes"])
			tr.TotalMarks = anyToUint64(rawMap["total_marks"])
			tr.ActiveParts = anyToUint64(rawMap["active_parts"])
		}
		tm := storage.TablePhysicalMeta{
			Database:          tr.Database,
			Name:              tr.Name,
			Engine:            tr.Engine,
			PartitionKey:      tr.PartitionKey,
			SortingKey:        tr.SortingKey,
			PrimaryKey:        tr.PrimaryKey,
			TotalRows:         tr.TotalRows,
			TotalBytes:        tr.TotalBytes,
			UncompressedBytes: tr.UncompressedBytes,
			TotalMarks:        tr.TotalMarks,
			ActiveParts:       tr.ActiveParts,
		}
		key := tm.Database + "." + tm.Name
		tableMap[key] = &tm
		orderedKeys = append(orderedKeys, key)
	}

	if len(orderedKeys) == 0 {
		return nil, nil
	}

	colsSQL := fmt.Sprintf(`
		SELECT
			database,
			table,
			name,
			type,
			default_kind,
			comment,
			is_in_partition_key,
			is_in_sorting_key,
			is_in_primary_key,
			toUInt64(data_compressed_bytes) AS compressed_bytes,
			toUInt64(data_uncompressed_bytes) AS uncompressed_bytes
		FROM system.columns
		%s
		ORDER BY database, table, position
	`, whereCols)

	colPayload, _, _, err := c.execFormat(colsSQL, "JSONEachRow")
	if err != nil {
		return nil, fmt.Errorf("chdb introspect system.columns: %w", err)
	}

	for _, line := range strings.Split(strings.TrimSpace(string(colPayload)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var rawMap map[string]any
		if err := json.Unmarshal([]byte(line), &rawMap); err != nil {
			return nil, err
		}
		db, _ := rawMap["database"].(string)
		tbl, _ := rawMap["table"].(string)
		tm, ok := tableMap[db+"."+tbl]
		if !ok {
			continue
		}
		colType, _ := rawMap["type"].(string)
		cm := storage.ColumnPhysicalMeta{
			Name:              fmt.Sprint(rawMap["name"]),
			Type:              colType,
			DefaultKind:       fmt.Sprint(rawMap["default_kind"]),
			Comment:           fmt.Sprint(rawMap["comment"]),
			IsInPartitionKey:  anyToUint64(rawMap["is_in_partition_key"]) == 1,
			IsInSortingKey:    anyToUint64(rawMap["is_in_sorting_key"]) == 1,
			IsInPrimaryKey:    anyToUint64(rawMap["is_in_primary_key"]) == 1,
			SortingKeyIndex:   -1,
			IsLowCardinality:  strings.Contains(colType, "LowCardinality("),
			IsJSON:            colType == "JSON" || strings.HasPrefix(colType, "JSON("),
			IsMap:             strings.HasPrefix(colType, "Map("),
			CompressedBytes:   anyToUint64(rawMap["compressed_bytes"]),
			UncompressedBytes: anyToUint64(rawMap["uncompressed_bytes"]),
			IndexTier:         storage.TierUnindexed,
		}
		if cm.IsInPrimaryKey {
			cm.IndexTier = storage.TierSortingKey
		} else if cm.IsInPartitionKey {
			cm.IndexTier = storage.TierPartitionKey
		} else if cm.IsLowCardinality {
			cm.IndexTier = storage.TierLowCardinality
		} else if cm.IsJSON || cm.IsMap {
			cm.IndexTier = storage.TierAttributeBag
		}
		tm.Columns = append(tm.Columns, cm)
	}

	out := make([]storage.TablePhysicalMeta, 0, len(orderedKeys))
	for _, k := range orderedKeys {
		out = append(out, *tableMap[k])
	}
	return out, nil
}

func anyToUint64(v any) uint64 {
	switch val := v.(type) {
	case float64:
		return uint64(val)
	case string:
		n, _ := strconv.ParseUint(val, 10, 64)
		return n
	case bool:
		if val {
			return 1
		}
	}
	return 0
}

func (c *chdbEngineConn) ExplainPreflight(ctx context.Context, querySQL string, _ map[string]any) (*storage.PreflightPlan, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	trimmed := strings.TrimSpace(strings.TrimRight(strings.TrimSpace(querySQL), ";"))
	upper := strings.ToUpper(trimmed)
	if !strings.HasPrefix(upper, "SELECT") && !strings.HasPrefix(upper, "WITH") {
		return &storage.PreflightPlan{RawJSON: "[]"}, nil
	}
	start := time.Now()
	raw, _, _, err := c.execFormat("EXPLAIN indexes = 1, json = 1 "+trimmed, "TabSeparatedRaw")
	if err != nil {
		return nil, fmt.Errorf("chdb explain: %w", err)
	}
	plan := byoc.ParseExplainJSON(string(raw))
	plan.ExplainLatency = time.Since(start)
	return plan, nil
}

func (c *chdbEngineConn) QueryArrowStream(
	ctx context.Context,
	req storage.QueryExecutionRequest,
	onEvent func(storage.ExecutionEvent),
) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	start := time.Now()
	qCtx, cancel := context.WithCancel(ctx)
	if req.QueryID != "" {
		c.mu.Lock()
		c.cancels[req.QueryID] = cancel
		c.mu.Unlock()
	}
	defer func() {
		if req.QueryID != "" {
			c.mu.Lock()
			delete(c.cancels, req.QueryID)
			c.mu.Unlock()
		}
		cancel()
	}()

	if err := qCtx.Err(); err != nil {
		return nil, err
	}
	if onEvent != nil {
		onEvent(storage.ExecutionEvent{
			QueryID:   req.QueryID,
			Stage:     "running",
			Elapsed:   time.Since(start),
			ElapsedMs: time.Since(start).Milliseconds(),
		})
	}

	cleanSQL := strings.TrimRight(strings.TrimSpace(req.SQL), ";")
	payload, rowsRead, bytesRead, err := c.execFormat(cleanSQL, "ArrowStream")
	if err != nil {
		if onEvent != nil {
			onEvent(storage.ExecutionEvent{
				QueryID:   req.QueryID,
				Stage:     "error",
				ElapsedMs: time.Since(start).Milliseconds(),
				Error:     err.Error(),
			})
		}
		return nil, err
	}

	if bytesRead == 0 {
		bytesRead = uint64(len(payload))
	}
	if onEvent != nil {
		onEvent(storage.ExecutionEvent{
			QueryID:   req.QueryID,
			Stage:     "completed",
			RowsRead:  rowsRead,
			BytesRead: bytesRead,
			Elapsed:   time.Since(start),
			ElapsedMs: time.Since(start).Milliseconds(),
		})
	}
	return io.NopCloser(bytes.NewReader(payload)), nil
}

func (c *chdbEngineConn) QueryJSONRows(
	ctx context.Context,
	req storage.QueryExecutionRequest,
) ([]map[string]any, []storage.ColumnMetaLite, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	cleanSQL := strings.TrimRight(strings.TrimSpace(req.SQL), ";")
	payload, _, _, err := c.execFormat(cleanSQL, "JSONEachRow")
	if err != nil {
		return nil, nil, err
	}

	var rowsOut []map[string]any
	var cols []storage.ColumnMetaLite
	seenCols := make(map[string]bool)

	for _, line := range strings.Split(strings.TrimSpace(string(payload)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			return nil, nil, err
		}
		for k := range m {
			if !seenCols[k] {
				seenCols[k] = true
				cols = append(cols, storage.ColumnMetaLite{Name: k, Type: "Dynamic"})
			}
		}
		rowsOut = append(rowsOut, m)
	}
	return rowsOut, cols, nil
}

func (c *chdbEngineConn) KillQuery(_ context.Context, queryID string) error {
	c.mu.Lock()
	cancel, ok := c.cancels[queryID]
	c.mu.Unlock()
	if ok && cancel != nil {
		cancel()
	}
	return nil
}

func (c *chdbEngineConn) ExecDDL(ctx context.Context, ddl string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, _, _, err := c.execFormat(ddl, "TabSeparated")
	return err
}

func (c *chdbEngineConn) InsertRows(ctx context.Context, table string, columns []string, rows [][]any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(rows) == 0 {
		return nil
	}
	var buf bytes.Buffer
	buf.WriteString(fmt.Sprintf("INSERT INTO %s (%s) FORMAT JSONEachRow\n", table, strings.Join(columns, ", ")))
	enc := json.NewEncoder(&buf)
	for _, r := range rows {
		m := make(map[string]any, len(columns))
		for i, col := range columns {
			if i < len(r) {
				m[col] = r[i]
			}
		}
		if err := enc.Encode(m); err != nil {
			return fmt.Errorf("encode chdb insert row: %w", err)
		}
	}
	_, _, _, err := c.execFormat(buf.String(), "TabSeparated")
	return err
}

func (c *chdbEngineConn) closeSessionOnly() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	sess := c.session
	c.session = nil
	c.mu.Unlock()

	if sess != nil {
		sess.Close()
	}
}

func (c *chdbEngineConn) Close() error {
	c.closeSessionOnly()
	if c.provider != nil {
		c.provider.unregisterSession(c)
	}
	return nil
}
