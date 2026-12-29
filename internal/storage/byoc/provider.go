package byoc

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/tls"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"

	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage/arrowstream"
)

// Provider implements storage.StorageProvider for remote BYOC ClickHouse clusters
// (and local ClickHouse instances connected via native TCP or HTTP).
type Provider struct {
	mode storage.DeploymentMode
}

func NewProvider() *Provider {
	return &Provider{mode: storage.ModeBYOCCluster}
}

func NewProviderWithMode(mode storage.DeploymentMode) *Provider {
	return &Provider{mode: mode}
}

func (p *Provider) Mode() storage.DeploymentMode {
	return p.mode
}

func (p *Provider) Open(ctx context.Context, cfg storage.ConnectionConfig) (storage.EngineConn, error) {
	if len(cfg.Endpoints) == 0 {
		return nil, fmt.Errorf("at least one ClickHouse endpoint is required")
	}

	proto := clickhouse.Native
	var tlsCfg *tls.Config
	httpScheme := "http"

	switch strings.ToLower(cfg.Protocol) {
	case "http":
		proto = clickhouse.HTTP
	case "http_tls", "https":
		proto = clickhouse.HTTP
		httpScheme = "https"
		tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12}
	case "native_tls", "tls":
		proto = clickhouse.Native
		tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12}
	default:
		proto = clickhouse.Native
	}

	dialTimeout := cfg.InitialWakeWait
	if dialTimeout <= 0 {
		dialTimeout = 30 * time.Second
	}

	dbName := cfg.Database
	if dbName == "" {
		dbName = "default"
	}

	user := cfg.Auth.Username
	if user == "" {
		user = "default"
	}

	opts := &clickhouse.Options{
		Addr:     cfg.Endpoints,
		Protocol: proto,
		TLS:      tlsCfg,
		Auth: clickhouse.Auth{
			Database: dbName,
			Username: user,
			Password: cfg.Auth.Password,
		},
		DialTimeout:     dialTimeout,
		MaxOpenConns:    16,
		MaxIdleConns:    8,
		ConnMaxLifetime: 15 * time.Minute,
		Compression: &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		},
	}

	if cfg.CustomDialer != nil {
		opts.DialContext = func(ctx context.Context, addr string) (net.Conn, error) {
			return cfg.CustomDialer(ctx, "tcp", addr)
		}
	}

	sqlDB := clickhouse.OpenDB(opts)
	sqlDB.SetMaxOpenConns(16)
	sqlDB.SetMaxIdleConns(8)
	sqlDB.SetConnMaxLifetime(15 * time.Minute)

	nativeDriver, err := clickhouse.Open(opts)
	if err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("open clickhouse driver: %w", err)
	}

	var httpClient *http.Client
	if proto == clickhouse.HTTP {
		transport := &http.Transport{
			TLSClientConfig:     tlsCfg,
			MaxIdleConns:        32,
			MaxIdleConnsPerHost: 16,
			IdleConnTimeout:     90 * time.Second,
			// Disable automatic Go transport gzip handling so we explicitly negotiate
			// Accept-Encoding: gzip + enable_http_compression=1 and stream/decompress directly.
			DisableCompression: true,
		}
		if cfg.CustomDialer != nil {
			transport.DialContext = cfg.CustomDialer
		} else {
			dialer := &net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}
			transport.DialContext = dialer.DialContext
			transport.Proxy = http.ProxyFromEnvironment
		}
		httpClient = &http.Client{Transport: transport}
	}

	conn := &Conn{
		cfg:        cfg,
		mode:       p.mode,
		proto:      proto,
		db:         sqlDB,
		driver:     nativeDriver,
		httpClient: httpClient,
		httpScheme: httpScheme,
		cancels:    make(map[string]context.CancelFunc),
	}

	pingCtx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	if err := conn.Ping(pingCtx); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("ping clickhouse %v: %w", cfg.Endpoints, err)
	}

	return conn, nil
}

func (p *Provider) Close() error {
	return nil
}

// Conn implements storage.EngineConn and storage.WritableEngineConn.
type Conn struct {
	cfg        storage.ConnectionConfig
	mode       storage.DeploymentMode
	proto      clickhouse.Protocol
	db         *sql.DB
	driver     clickhouse.Conn
	httpClient *http.Client
	httpScheme string

	mu         sync.Mutex
	cachedCaps *storage.Capabilities
	cancels    map[string]context.CancelFunc
}

func (c *Conn) Ping(ctx context.Context) error {
	return c.db.PingContext(ctx)
}

func (c *Conn) Capabilities(ctx context.Context) (storage.Capabilities, error) {
	c.mu.Lock()
	if c.cachedCaps != nil {
		caps := *c.cachedCaps
		c.mu.Unlock()
		return caps, nil
	}
	c.mu.Unlock()

	var version string
	if err := c.db.QueryRowContext(ctx, "SELECT version()").Scan(&version); err != nil {
		return storage.Capabilities{}, fmt.Errorf("select version: %w", err)
	}

	// Probe support for native JSON and TimeSeries engines from system.table_engines & system.data_type_families
	var hasJSON uint64
	_ = c.db.QueryRowContext(ctx, "SELECT count() FROM system.data_type_families WHERE lower(name) = 'json'").Scan(&hasJSON)

	var hasTimeSeries uint64
	_ = c.db.QueryRowContext(ctx, "SELECT count() FROM system.table_engines WHERE name = 'TimeSeries'").Scan(&hasTimeSeries)

	caps := storage.Capabilities{
		Mode:                 c.mode,
		ServerVersion:        version,
		SupportsNativeJSON:   hasJSON > 0,
		SupportsTimeSeries:   hasTimeSeries > 0,
		SupportsProgressPush: c.proto == clickhouse.Native,
		AllowTelemetryIngest: !c.cfg.ReadOnly,
	}

	c.mu.Lock()
	c.cachedCaps = &caps
	c.mu.Unlock()
	return caps, nil
}

func (c *Conn) IntrospectCatalog(ctx context.Context, dbFilter string) ([]storage.TablePhysicalMeta, error) {
	whereTables := "WHERE t.database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')"
	whereCols := "WHERE database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')"
	var args []any
	if dbFilter != "" && dbFilter != "*" {
		whereTables = "WHERE t.database = ?"
		whereCols = "WHERE database = ?"
		args = append(args, dbFilter)
	}

	// 1. Query system.tables merged with active part metrics from system.parts
	tablesSQL := fmt.Sprintf(`
		SELECT
			t.database,
			t.name,
			t.engine,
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
		ORDER BY (t.database = 'system') ASC, total_rows DESC, t.database ASC, t.name ASC
		LIMIT 250
	`, whereTables)

	rows, err := c.db.QueryContext(ctx, tablesSQL, args...)
	if err != nil {
		return nil, fmt.Errorf("introspect system.tables: %w", err)
	}
	defer rows.Close()

	tableMap := make(map[string]*storage.TablePhysicalMeta)
	var orderedKeys []string

	for rows.Next() {
		var tm storage.TablePhysicalMeta
		if err := rows.Scan(
			&tm.Database,
			&tm.Name,
			&tm.Engine,
			&tm.PartitionKey,
			&tm.SortingKey,
			&tm.PrimaryKey,
			&tm.TotalRows,
			&tm.TotalBytes,
			&tm.UncompressedBytes,
			&tm.TotalMarks,
			&tm.ActiveParts,
		); err != nil {
			return nil, fmt.Errorf("scan system.tables: %w", err)
		}
		tm.SortingKeyColumns = splitSortingKeyColumns(tm.SortingKey)
		key := tm.Database + "." + tm.Name
		tableMap[key] = &tm
		orderedKeys = append(orderedKeys, key)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	if len(orderedKeys) == 0 {
		return nil, nil
	}

	// 2. Query system.columns for all discovered tables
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
			toUInt64(data_compressed_bytes),
			toUInt64(data_uncompressed_bytes)
		FROM system.columns
		%s
		ORDER BY database, table, position
	`, whereCols)

	colRows, err := c.db.QueryContext(ctx, colsSQL, args...)
	if err != nil {
		return nil, fmt.Errorf("introspect system.columns: %w", err)
	}
	defer colRows.Close()

	for colRows.Next() {
		var db, tbl string
		var cm storage.ColumnPhysicalMeta
		var inPart, inSort, inPK uint8
		if err := colRows.Scan(
			&db,
			&tbl,
			&cm.Name,
			&cm.Type,
			&cm.DefaultKind,
			&cm.Comment,
			&inPart,
			&inSort,
			&inPK,
			&cm.CompressedBytes,
			&cm.UncompressedBytes,
		); err != nil {
			return nil, fmt.Errorf("scan system.columns: %w", err)
		}
		tm, ok := tableMap[db+"."+tbl]
		if !ok {
			continue
		}

		cm.IsInPartitionKey = inPart == 1
		cm.IsInSortingKey = inSort == 1
		cm.IsInPrimaryKey = inPK == 1
		cm.IsLowCardinality = strings.Contains(cm.Type, "LowCardinality(")
		cm.IsJSON = cm.Type == "JSON" || strings.HasPrefix(cm.Type, "JSON(")
		cm.IsMap = strings.HasPrefix(cm.Type, "Map(")
		cm.SortingKeyIndex = findSortingKeyIndex(tm.SortingKeyColumns, cm.Name)
		cm.IndexTier = classifyColumnTier(cm)

		tm.Columns = append(tm.Columns, cm)
	}

	result := make([]storage.TablePhysicalMeta, 0, len(orderedKeys))
	for _, k := range orderedKeys {
		tm := tableMap[k]
		result = append(result, *tm)
	}
	return result, nil
}

// ExplainPreflight runs EXPLAIN indexes = 1, json = 1 and parses ClickHouse's plan tree.
func (c *Conn) ExplainPreflight(ctx context.Context, querySQL string, _ map[string]any) (*storage.PreflightPlan, error) {
	trimmed := strings.TrimSpace(strings.TrimRight(strings.TrimSpace(querySQL), ";"))
	upper := strings.ToUpper(trimmed)
	if !strings.HasPrefix(upper, "SELECT") && !strings.HasPrefix(upper, "WITH") {
		return &storage.PreflightPlan{
			RawJSON: "[]",
		}, nil
	}

	start := time.Now()
	explainSQL := "EXPLAIN indexes = 1, json = 1 " + trimmed

	execCtx := c.buildClickHouseContext(ctx, storage.QueryExecutionRequest{
		Limits: storage.ExecutionLimits{
			MaxExecutionTime: 5 * time.Second,
			ReadOnlyMode:     c.readOnlySetting(),
		},
	}, nil)

	rows, err := c.db.QueryContext(execCtx, explainSQL)
	if err != nil {
		return nil, fmt.Errorf("explain query: %w", err)
	}
	defer rows.Close()

	var lines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			return nil, fmt.Errorf("scan explain line: %w", err)
		}
		lines = append(lines, line)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	rawJSON := strings.Join(lines, "\n")
	plan := ParseExplainJSON(rawJSON)
	plan.ExplainLatency = time.Since(start)
	return plan, nil
}

func (c *Conn) QueryArrowStream(
	ctx context.Context,
	req storage.QueryExecutionRequest,
	onEvent func(storage.ExecutionEvent),
) (io.ReadCloser, error) {
	start := time.Now()
	qCtx, cancel := context.WithCancel(ctx)
	if req.Limits.MaxExecutionTime > 0 {
		qCtx, cancel = context.WithTimeout(ctx, req.Limits.MaxExecutionTime+5*time.Second)
	}
	c.registerCancel(req.QueryID, cancel)

	cleanSQL := strings.TrimRight(strings.TrimSpace(req.SQL), ";")

	if c.proto == clickhouse.HTTP && c.httpClient != nil {
		return c.queryArrowStreamHTTP(qCtx, cancel, req, cleanSQL, start, onEvent)
	}
	return c.queryArrowStreamRows(qCtx, cancel, req, cleanSQL, start, onEvent)
}

type clickHouseHTTPSummary struct {
	ReadRows   uint64
	ReadBytes  uint64
	TotalRows  uint64
	ResultRows uint64
}

func parseClickHouseSummary(raw string) clickHouseHTTPSummary {
	if raw == "" {
		return clickHouseHTTPSummary{}
	}
	var m map[string]string
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		return clickHouseHTTPSummary{}
	}
	parseU64 := func(k string) uint64 {
		v, _ := strconv.ParseUint(m[k], 10, 64)
		return v
	}
	return clickHouseHTTPSummary{
		ReadRows:   parseU64("read_rows"),
		ReadBytes:  parseU64("read_bytes"),
		TotalRows:  parseU64("total_rows_to_read"),
		ResultRows: parseU64("result_rows"),
	}
}

func isArrowUnsupportedJSONError(headerCode, body string) bool {
	if strings.TrimSpace(headerCode) == "50" {
		return true
	}
	return strings.Contains(body, "UNKNOWN_TYPE") || strings.Contains(body, "Code: 50")
}

// queryArrowStreamHTTP streams raw ClickHouse `FORMAT ArrowStream` IPC bytes directly over
// gzip-compressed HTTP with zero row-by-row Go transcoding, falling back transparently to
// StreamSQLRows only if ClickHouse 25.12 rejects an unsupported physical type (such as raw JSON, Code: 50).
func (c *Conn) queryArrowStreamHTTP(
	qCtx context.Context,
	cancel context.CancelFunc,
	req storage.QueryExecutionRequest,
	cleanSQL string,
	start time.Time,
	onEvent func(storage.ExecutionEvent),
) (io.ReadCloser, error) {
	endpoint := strings.TrimSpace(c.cfg.Endpoints[0])
	endpoint = strings.TrimPrefix(strings.TrimPrefix(endpoint, "http://"), "https://")
	endpoint = strings.TrimRight(endpoint, "/")

	dbName := c.cfg.Database
	if dbName == "" {
		dbName = "default"
	}

	ro := req.Limits.ReadOnlyMode
	if c.cfg.ReadOnly && ro == 0 {
		ro = 2
	}

	params := url.Values{}
	params.Set("database", dbName)
	params.Set("default_format", "ArrowStream")
	params.Set("enable_http_compression", "1")
	if ro != 1 {
		params.Set("output_format_arrow_compression_method", "none")
		params.Set("output_format_arrow_string_as_string", "1")
	}
	if req.QueryID != "" {
		params.Set("query_id", req.QueryID)
	}
	if req.QuotaKey != "" {
		params.Set("quota_key", req.QuotaKey)
	}
	if req.Limits.MaxBytesToRead > 0 {
		params.Set("max_bytes_to_read", strconv.FormatUint(req.Limits.MaxBytesToRead, 10))
	}
	if req.Limits.MaxRowsToRead > 0 {
		params.Set("max_rows_to_read", strconv.FormatUint(req.Limits.MaxRowsToRead, 10))
	}
	if req.Limits.MaxExecutionTime > 0 {
		sec := int(req.Limits.MaxExecutionTime.Seconds())
		if sec < 1 {
			sec = 1
		}
		params.Set("max_execution_time", strconv.Itoa(sec))
	}
	if ro > 0 {
		params.Set("readonly", strconv.Itoa(int(ro)))
	}

	method := http.MethodGet
	var bodyReader io.Reader
	if len(cleanSQL) <= 4096 {
		params.Set("query", cleanSQL)
	} else {
		method = http.MethodPost
		bodyReader = strings.NewReader(cleanSQL)
	}

	reqURL := fmt.Sprintf("%s://%s/?%s", c.httpScheme, endpoint, params.Encode())
	httpReq, err := http.NewRequestWithContext(qCtx, method, reqURL, bodyReader)
	if err != nil {
		c.unregisterCancel(req.QueryID)
		cancel()
		return nil, fmt.Errorf("build clickhouse http request: %w", err)
	}

	httpReq.Header.Set("Accept-Encoding", "gzip")
	user := c.cfg.Auth.Username
	if user == "" {
		user = "default"
	}
	if c.cfg.Auth.Token != "" && c.cfg.Auth.Password == "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.cfg.Auth.Token)
	} else {
		httpReq.SetBasicAuth(user, c.cfg.Auth.Password)
	}

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		c.unregisterCancel(req.QueryID)
		cancel()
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

	var rawStream io.Reader = resp.Body
	var gzReader *gzip.Reader
	if strings.EqualFold(resp.Header.Get("Content-Encoding"), "gzip") {
		gz, gzErr := gzip.NewReader(resp.Body)
		if gzErr != nil {
			_ = resp.Body.Close()
			c.unregisterCancel(req.QueryID)
			cancel()
			return nil, fmt.Errorf("init clickhouse gzip stream: %w", gzErr)
		}
		gzReader = gz
		rawStream = gz
	}

	closeHTTP := func() {
		if gzReader != nil {
			_ = gzReader.Close()
		}
		_ = resp.Body.Close()
	}

	if resp.StatusCode != http.StatusOK {
		errBytes, _ := io.ReadAll(io.LimitReader(rawStream, 64*1024))
		closeHTTP()
		errText := strings.TrimSpace(string(errBytes))
		if isArrowUnsupportedJSONError(resp.Header.Get("X-ClickHouse-Exception-Code"), errText) {
			return c.queryArrowStreamRows(qCtx, cancel, req, cleanSQL, start, onEvent)
		}

		c.unregisterCancel(req.QueryID)
		cancel()
		if errText == "" {
			errText = resp.Status
		}
		httpErr := fmt.Errorf("clickhouse http %d: %s", resp.StatusCode, errText)
		if onEvent != nil {
			onEvent(storage.ExecutionEvent{
				QueryID:   req.QueryID,
				Stage:     "error",
				ElapsedMs: time.Since(start).Milliseconds(),
				Error:     httpErr.Error(),
			})
		}
		return nil, httpErr
	}

	// Verify Apache Arrow IPC continuation framing (0xFFFFFFFF) before streaming through,
	// catching any inline exception emitted after HTTP 200 headers.
	br := bufio.NewReaderSize(rawStream, 64*1024)
	hdr, peekErr := br.Peek(4)
	if len(hdr) < 4 || hdr[0] != 0xFF || hdr[1] != 0xFF || hdr[2] != 0xFF || hdr[3] != 0xFF {
		errBytes, _ := io.ReadAll(io.LimitReader(br, 64*1024))
		closeHTTP()
		errText := strings.TrimSpace(string(errBytes))
		if isArrowUnsupportedJSONError(resp.Header.Get("X-ClickHouse-Exception-Code"), errText) {
			return c.queryArrowStreamRows(qCtx, cancel, req, cleanSQL, start, onEvent)
		}

		c.unregisterCancel(req.QueryID)
		cancel()
		if errText == "" && peekErr != nil {
			errText = peekErr.Error()
		}
		frameErr := fmt.Errorf("invalid clickhouse arrow ipc stream: %s", errText)
		if onEvent != nil {
			onEvent(storage.ExecutionEvent{
				QueryID:   req.QueryID,
				Stage:     "error",
				ElapsedMs: time.Since(start).Milliseconds(),
				Error:     frameErr.Error(),
			})
		}
		return nil, frameErr
	}

	summary := parseClickHouseSummary(resp.Header.Get("X-ClickHouse-Summary"))
	if onEvent != nil {
		onEvent(storage.ExecutionEvent{
			QueryID:         req.QueryID,
			Stage:           "running",
			RowsRead:        summary.ReadRows,
			BytesRead:       summary.ReadBytes,
			TotalRowsApprox: summary.TotalRows,
			ResultRows:      summary.ResultRows,
			Elapsed:         time.Since(start),
			ElapsedMs:       time.Since(start).Milliseconds(),
		})
	}

	return &httpArrowStreamReader{
		conn:    c,
		queryID: req.QueryID,
		start:   start,
		summary: summary,
		resp:    resp,
		gz:      gzReader,
		br:      br,
		cancel:  cancel,
		onEvent: onEvent,
	}, nil
}

type httpArrowStreamReader struct {
	conn          *Conn
	queryID       string
	start         time.Time
	summary       clickHouseHTTPSummary
	resp          *http.Response
	gz            *gzip.Reader
	br            *bufio.Reader
	cancel        context.CancelFunc
	onEvent       func(storage.ExecutionEvent)
	streamedBytes uint64
	finishOnce    sync.Once
	closeOnce     sync.Once
}

func (r *httpArrowStreamReader) Read(p []byte) (int, error) {
	n, err := r.br.Read(p)
	if n > 0 {
		r.streamedBytes += uint64(n)
	}
	if err == io.EOF {
		r.emitFinal(nil)
	} else if err != nil {
		r.emitFinal(err)
	}
	return n, err
}

func (r *httpArrowStreamReader) emitFinal(readErr error) {
	r.finishOnce.Do(func() {
		if r.onEvent == nil {
			return
		}
		if trailerSummary := r.resp.Trailer.Get("X-ClickHouse-Summary"); trailerSummary != "" {
			ts := parseClickHouseSummary(trailerSummary)
			if ts.ReadRows > 0 {
				r.summary.ReadRows = ts.ReadRows
			}
			if ts.ReadBytes > 0 {
				r.summary.ReadBytes = ts.ReadBytes
			}
			if ts.TotalRows > 0 {
				r.summary.TotalRows = ts.TotalRows
			}
			if ts.ResultRows > 0 {
				r.summary.ResultRows = ts.ResultRows
			}
		}
		bytesRead := r.summary.ReadBytes
		if bytesRead == 0 {
			bytesRead = r.streamedBytes
		}
		elapsed := time.Since(r.start)
		if readErr != nil {
			r.onEvent(storage.ExecutionEvent{
				QueryID:   r.queryID,
				Stage:     "error",
				RowsRead:  r.summary.ReadRows,
				BytesRead: bytesRead,
				Elapsed:   elapsed,
				ElapsedMs: elapsed.Milliseconds(),
				Error:     readErr.Error(),
			})
			return
		}
		r.onEvent(storage.ExecutionEvent{
			QueryID:         r.queryID,
			Stage:           "completed",
			RowsRead:        r.summary.ReadRows,
			BytesRead:       bytesRead,
			TotalRowsApprox: r.summary.TotalRows,
			ResultRows:      r.summary.ResultRows,
			Elapsed:         elapsed,
			ElapsedMs:       elapsed.Milliseconds(),
		})
	})
}

func (r *httpArrowStreamReader) Close() error {
	var closeErr error
	r.closeOnce.Do(func() {
		// ipc.NewReader stops reading immediately upon consuming the 8-byte Arrow EOS marker
		// without issuing one extra Read() to observe io.EOF; check if underlying stream is at EOF.
		if _, peekErr := r.br.Peek(1); peekErr == io.EOF {
			r.emitFinal(nil)
		}
		if r.gz != nil {
			_ = r.gz.Close()
		}
		// Drain any trailing HTTP chunk framing so Keep-Alive connections remain reusable.
		_, _ = io.Copy(io.Discard, io.LimitReader(r.resp.Body, 4096))
		closeErr = r.resp.Body.Close()
		r.conn.unregisterCancel(r.queryID)
		r.cancel()
	})
	return closeErr
}

func (c *Conn) queryArrowStreamRows(
	qCtx context.Context,
	cancel context.CancelFunc,
	req storage.QueryExecutionRequest,
	cleanSQL string,
	start time.Time,
	onEvent func(storage.ExecutionEvent),
) (io.ReadCloser, error) {
	var lastRowsRead, lastBytesRead, lastTotalApprox, profileBlocks uint64
	var progMu sync.Mutex

	chCtx := c.buildClickHouseContext(qCtx, req, func(ev storage.ExecutionEvent) {
		progMu.Lock()
		if ev.RowsRead > 0 {
			lastRowsRead = ev.RowsRead
		}
		if ev.BytesRead > 0 {
			lastBytesRead = ev.BytesRead
		}
		if ev.TotalRowsApprox > 0 {
			lastTotalApprox = ev.TotalRowsApprox
		}
		if ev.ProfileBlocks > 0 {
			profileBlocks = ev.ProfileBlocks
		}
		ev.RowsRead = lastRowsRead
		ev.BytesRead = lastBytesRead
		ev.TotalRowsApprox = lastTotalApprox
		ev.ProfileBlocks = profileBlocks
		ev.Elapsed = time.Since(start)
		ev.ElapsedMs = ev.Elapsed.Milliseconds()
		progMu.Unlock()

		if onEvent != nil {
			onEvent(ev)
		}
	})

	rows, err := c.db.QueryContext(chCtx, cleanSQL)
	if err != nil {
		c.unregisterCancel(req.QueryID)
		cancel()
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

	pr, pw := io.Pipe()
	go func() {
		defer c.unregisterCancel(req.QueryID)
		defer cancel()

		var streamedRows uint64
		err := arrowstream.StreamSQLRows(rows, pw, func(total uint64) {
			streamedRows = total
			if onEvent != nil {
				progMu.Lock()
				ev := storage.ExecutionEvent{
					QueryID:         req.QueryID,
					Stage:           "streaming",
					RowsRead:        lastRowsRead,
					BytesRead:       lastBytesRead,
					TotalRowsApprox: lastTotalApprox,
					ResultRows:      streamedRows,
					ProfileBlocks:   profileBlocks,
					Elapsed:         time.Since(start),
					ElapsedMs:       time.Since(start).Milliseconds(),
				}
				progMu.Unlock()
				onEvent(ev)
			}
		})

		if err != nil {
			if onEvent != nil {
				onEvent(storage.ExecutionEvent{
					QueryID:   req.QueryID,
					Stage:     "error",
					ElapsedMs: time.Since(start).Milliseconds(),
					Error:     err.Error(),
				})
			}
			_ = pw.CloseWithError(err)
			return
		}

		if onEvent != nil {
			progMu.Lock()
			ev := storage.ExecutionEvent{
				QueryID:         req.QueryID,
				Stage:           "completed",
				RowsRead:        lastRowsRead,
				BytesRead:       lastBytesRead,
				TotalRowsApprox: lastTotalApprox,
				ResultRows:      streamedRows,
				ProfileBlocks:   profileBlocks,
				Elapsed:         time.Since(start),
				ElapsedMs:       time.Since(start).Milliseconds(),
			}
			progMu.Unlock()
			onEvent(ev)
		}
		_ = pw.Close()
	}()

	return pr, nil
}

func (c *Conn) QueryJSONRows(
	ctx context.Context,
	req storage.QueryExecutionRequest,
) ([]map[string]any, []storage.ColumnMetaLite, error) {
	chCtx := c.buildClickHouseContext(ctx, req, nil)
	cleanSQL := strings.TrimRight(strings.TrimSpace(req.SQL), ";")

	rows, err := c.db.QueryContext(chCtx, cleanSQL)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	colTypes, err := rows.ColumnTypes()
	if err != nil {
		return nil, nil, err
	}

	cols := make([]storage.ColumnMetaLite, len(colTypes))
	for i, ct := range colTypes {
		cols[i] = storage.ColumnMetaLite{
			Name: ct.Name(),
			Type: ct.DatabaseTypeName(),
		}
	}

	scanVals := make([]any, len(cols))
	scanPtrs := make([]any, len(cols))
	for i := range scanVals {
		scanPtrs[i] = &scanVals[i]
	}

	var out []map[string]any
	for rows.Next() {
		if err := rows.Scan(scanPtrs...); err != nil {
			return nil, nil, err
		}
		rowMap := make(map[string]any, len(cols))
		for i, col := range cols {
			rowMap[col.Name] = arrowstream.NormalizeValue(scanVals[i])
			scanVals[i] = nil
		}
		out = append(out, rowMap)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return out, cols, nil
}

func (c *Conn) KillQuery(ctx context.Context, queryID string) error {
	c.mu.Lock()
	cancel, ok := c.cancels[queryID]
	c.mu.Unlock()
	if ok && cancel != nil {
		cancel()
	}
	if queryID == "" || c.cfg.ReadOnly {
		return nil
	}
	killCtx, killCancel := context.WithTimeout(ctx, 3*time.Second)
	defer killCancel()
	_, err := c.db.ExecContext(killCtx, "KILL QUERY WHERE query_id = ? ASYNC", queryID)
	return err
}

func (c *Conn) ExecDDL(ctx context.Context, ddl string) error {
	if c.cfg.ReadOnly {
		return fmt.Errorf("connection %q is read-only", c.cfg.ID)
	}
	_, err := c.db.ExecContext(ctx, ddl)
	return err
}

func (c *Conn) InsertRows(ctx context.Context, table string, columns []string, rows [][]any) error {
	if c.cfg.ReadOnly {
		return fmt.Errorf("connection %q is read-only", c.cfg.ID)
	}
	if len(rows) == 0 {
		return nil
	}
	query := fmt.Sprintf("INSERT INTO %s (%s)", table, strings.Join(columns, ", "))
	batch, err := c.driver.PrepareBatch(ctx, query)
	if err != nil {
		return fmt.Errorf("prepare batch %s: %w", table, err)
	}
	for _, r := range rows {
		if err := batch.Append(r...); err != nil {
			return fmt.Errorf("append batch row: %w", err)
		}
	}
	return batch.Send()
}

func (c *Conn) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	err1 := c.db.Close()
	err2 := c.driver.Close()
	if err1 != nil {
		return err1
	}
	return err2
}

func (c *Conn) readOnlySetting() uint8 {
	if c.cfg.ReadOnly {
		return 2
	}
	return 0
}

func (c *Conn) registerCancel(queryID string, cancel context.CancelFunc) {
	if queryID == "" {
		return
	}
	c.mu.Lock()
	c.cancels[queryID] = cancel
	c.mu.Unlock()
}

func (c *Conn) unregisterCancel(queryID string) {
	if queryID == "" {
		return
	}
	c.mu.Lock()
	delete(c.cancels, queryID)
	c.mu.Unlock()
}

func (c *Conn) ensureCapabilitiesCached(ctx context.Context) bool {
	c.mu.Lock()
	hasCaps := c.cachedCaps != nil
	var supportsJSON bool
	if hasCaps {
		supportsJSON = c.cachedCaps.SupportsNativeJSON
	}
	c.mu.Unlock()
	if hasCaps {
		return supportsJSON
	}
	probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	caps, err := c.Capabilities(probeCtx)
	if err != nil {
		return false
	}
	return caps.SupportsNativeJSON
}

func (c *Conn) buildClickHouseContext(
	ctx context.Context,
	req storage.QueryExecutionRequest,
	onEvent func(storage.ExecutionEvent),
) context.Context {
	settings := clickhouse.Settings{}
	ro := req.Limits.ReadOnlyMode
	if c.cfg.ReadOnly && ro == 0 {
		ro = 2
	}
	// If server supports modern ClickHouse JSON type, serialize raw JSON columns as strings over Native/HTTP block protocol
	// unless session is locked to strict readonly=1 (readonly=2 and readonly=0 both permit format settings).
	if ro != 1 && c.ensureCapabilitiesCached(ctx) {
		settings["output_format_native_write_json_as_string"] = 1
	}
	if req.Limits.MaxBytesToRead > 0 {
		settings["max_bytes_to_read"] = req.Limits.MaxBytesToRead
	}
	if req.Limits.MaxRowsToRead > 0 {
		settings["max_rows_to_read"] = req.Limits.MaxRowsToRead
	}
	if req.Limits.MaxExecutionTime > 0 {
		sec := int(req.Limits.MaxExecutionTime.Seconds())
		if sec < 1 {
			sec = 1
		}
		settings["max_execution_time"] = sec
	}
	// Note: setting readonly=2 inside an unprivileged user session is allowed, and for default
	// admin sessions it locks that single query execution to read-only!
	if ro > 0 {
		settings["readonly"] = ro
	}

	var opts []clickhouse.QueryOption
	if len(settings) > 0 {
		opts = append(opts, clickhouse.WithSettings(settings))
	}
	if req.QueryID != "" {
		opts = append(opts, clickhouse.WithQueryID(req.QueryID))
	}
	if req.QuotaKey != "" {
		opts = append(opts, clickhouse.WithQuotaKey(req.QuotaKey))
	}
	if onEvent != nil {
		opts = append(opts,
			clickhouse.WithProgress(func(p *clickhouse.Progress) {
				onEvent(storage.ExecutionEvent{
					QueryID:         req.QueryID,
					Stage:           "running",
					RowsRead:        p.Rows,
					BytesRead:       p.Bytes,
					TotalRowsApprox: p.TotalRows,
				})
			}),
			clickhouse.WithProfileInfo(func(pi *clickhouse.ProfileInfo) {
				onEvent(storage.ExecutionEvent{
					QueryID:       req.QueryID,
					Stage:         "running",
					ProfileBlocks: pi.Blocks,
				})
			}),
		)
	}
	return clickhouse.Context(ctx, opts...)
}

// ParseExplainJSON recursively walks ClickHouse's EXPLAIN indexes = 1, json = 1 plan tree.
func ParseExplainJSON(rawJSON string) *storage.PreflightPlan {
	plan := &storage.PreflightPlan{
		RawJSON: rawJSON,
	}

	type explainNode struct {
		NodeType    string                      `json:"Node Type"`
		Description string                      `json:"Description"`
		Indexes     []storage.ExplainIndexUsage `json:"Indexes"`
		Plans       []explainNode               `json:"Plans"`
	}
	type explainRoot struct {
		Plan explainNode `json:"Plan"`
	}

	var roots []explainRoot
	if err := json.Unmarshal([]byte(rawJSON), &roots); err != nil {
		return plan
	}

	tableSet := make(map[string]struct{})
	var walk func(n explainNode)
	walk = func(n explainNode) {
		if strings.HasPrefix(n.NodeType, "ReadFromMergeTree") || strings.HasPrefix(n.NodeType, "ReadFrom") {
			if n.Description != "" && !strings.HasPrefix(n.Description, "(") {
				tableSet[n.Description] = struct{}{}
			}
		}
		if len(n.Indexes) > 0 {
			first := n.Indexes[0]
			last := n.Indexes[len(n.Indexes)-1]
			plan.InitialParts += first.InitialParts
			plan.InitialGranules += first.InitialGranules
			plan.SelectedParts += last.SelectedParts
			plan.SelectedGranules += last.SelectedGranules

			for _, idx := range n.Indexes {
				plan.Indexes = append(plan.Indexes, idx)
				switch idx.Type {
				case "PrimaryKey":
					if idx.Condition != "" && idx.Condition != "true" {
						plan.PrimaryKeyHit = true
						plan.KeyCondition = idx.Condition
						plan.SearchAlgorithm = idx.SearchAlgorithm
					}
				case "Partition", "MinMax":
					if idx.Condition != "" && idx.Condition != "true" {
						plan.PartitionHit = true
					}
				}
			}
		}
		for _, child := range n.Plans {
			walk(child)
		}
	}

	for _, r := range roots {
		walk(r.Plan)
	}

	for tbl := range tableSet {
		plan.TablesScanned = append(plan.TablesScanned, tbl)
	}
	sort.Strings(plan.TablesScanned)
	return plan
}

func splitSortingKeyColumns(sortingKey string) []string {
	if strings.TrimSpace(sortingKey) == "" {
		return nil
	}
	var parts []string
	depth := 0
	start := 0
	for i, r := range sortingKey {
		switch r {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				tok := strings.TrimSpace(sortingKey[start:i])
				if tok != "" {
					parts = append(parts, extractBaseIdentifier(tok))
				}
				start = i + 1
			}
		}
	}
	if last := strings.TrimSpace(sortingKey[start:]); last != "" {
		parts = append(parts, extractBaseIdentifier(last))
	}
	return parts
}

func extractBaseIdentifier(expr string) string {
	expr = strings.TrimSpace(expr)
	if open := strings.IndexByte(expr, '('); open != -1 && strings.HasSuffix(expr, ")") {
		inner := expr[open+1 : len(expr)-1]
		if comma := strings.IndexByte(inner, ','); comma != -1 {
			inner = inner[:comma]
		}
		return strings.TrimSpace(inner)
	}
	return expr
}

func findSortingKeyIndex(cols []string, colName string) int {
	for i, c := range cols {
		if c == colName {
			return i
		}
	}
	return -1
}

func classifyColumnTier(cm storage.ColumnPhysicalMeta) storage.IndexTier {
	if cm.SortingKeyIndex == 0 {
		return storage.TierPrimaryKeyPrefix
	}
	if cm.IsInSortingKey || cm.IsInPrimaryKey {
		return storage.TierSortingKey
	}
	if cm.IsInPartitionKey {
		return storage.TierPartitionKey
	}
	if cm.IsLowCardinality {
		return storage.TierLowCardinality
	}
	if cm.IsJSON || cm.IsMap {
		return storage.TierAttributeBag
	}
	return storage.TierUnindexed
}
