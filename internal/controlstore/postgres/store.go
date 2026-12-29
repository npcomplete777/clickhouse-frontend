package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/npcomplete777/clickhouse-frontend/internal/controlstore"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/pkg/semantic"
)

const defaultMaxConns = 8

type pooledConn struct {
	conn     *pgx.Conn
	lastUsed time.Time
}

type connPool struct {
	cfg    *pgx.ConnConfig
	sem    chan struct{}
	mu     sync.Mutex
	idle   []pooledConn
	closed bool
}

func newConnPool(ctx context.Context, dsn string, maxConns int) (*connPool, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, fmt.Errorf("postgres dsn is required")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse postgres dsn: %w", err)
	}
	if cfg.ConnectTimeout == 0 {
		cfg.ConnectTimeout = 10 * time.Second
	}
	if maxConns <= 0 {
		maxConns = defaultMaxConns
	}
	p := &connPool{
		cfg: cfg,
		sem: make(chan struct{}, maxConns),
	}
	conn, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}
	p.release(conn, false)
	return p, nil
}

func (p *connPool) acquire(ctx context.Context) (*pgx.Conn, error) {
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return nil, errors.New("postgres controlstore is closed")
	}

	select {
	case p.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			<-p.sem
			return nil, errors.New("postgres controlstore is closed")
		}
		var pc pooledConn
		hasIdle := len(p.idle) > 0
		if hasIdle {
			pc = p.idle[len(p.idle)-1]
			p.idle = p.idle[:len(p.idle)-1]
		}
		p.mu.Unlock()

		if !hasIdle {
			break
		}
		if pc.conn == nil || pc.conn.IsClosed() {
			continue
		}
		if time.Since(pc.lastUsed) > 30*time.Second {
			if err := pc.conn.Ping(ctx); err != nil {
				_ = pc.conn.Close(ctx)
				continue
			}
		}
		return pc.conn, nil
	}

	conn, err := pgx.ConnectConfig(ctx, p.cfg.Copy())
	if err != nil {
		<-p.sem
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	return conn, nil
}

func (p *connPool) release(conn *pgx.Conn, discard bool) {
	if conn == nil {
		<-p.sem
		return
	}
	if discard || conn.IsClosed() || conn.PgConn().TxStatus() != 'I' {
		_ = conn.Close(context.Background())
		<-p.sem
		return
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		_ = conn.Close(context.Background())
		<-p.sem
		return
	}
	p.idle = append(p.idle, pooledConn{
		conn:     conn,
		lastUsed: time.Now(),
	})
	p.mu.Unlock()
	<-p.sem
}

func (p *connPool) withConn(ctx context.Context, fn func(conn *pgx.Conn) error) error {
	conn, err := p.acquire(ctx)
	if err != nil {
		return err
	}
	err = fn(conn)
	discard := err != nil && !errors.Is(err, pgx.ErrNoRows) && conn.IsClosed()
	p.release(conn, discard)
	return err
}

func (p *connPool) close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	idle := p.idle
	p.idle = nil
	p.mu.Unlock()

	var firstErr error
	bg := context.Background()
	for _, pc := range idle {
		if pc.conn != nil && !pc.conn.IsClosed() {
			if err := pc.conn.Close(bg); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// Store implements controlstore.ControlStore backed by PostgreSQL for stateless
// horizontally scaled multi-tenant deployments.
type Store struct {
	pool *connPool
	box  *controlstore.SecretBox
}

// Open returns a PostgreSQL-backed ControlStore with AES-256-GCM credential encryption at rest.
func Open(dsn, masterKey string) (controlstore.ControlStore, error) {
	box, err := controlstore.NewSecretBox(masterKey)
	if err != nil {
		return nil, err
	}

	initCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := newConnPool(initCtx, dsn, defaultMaxConns)
	if err != nil {
		return nil, err
	}

	s := &Store{
		pool: pool,
		box:  box,
	}
	if err := s.migrate(initCtx); err != nil {
		_ = pool.close()
		return nil, fmt.Errorf("migrate postgres controlstore: %w", err)
	}
	return s, nil
}

func (s *Store) migrate(ctx context.Context) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS connections (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL,
			mode TEXT NOT NULL,
			protocol TEXT NOT NULL,
			endpoints_json TEXT NOT NULL,
			database_name TEXT NOT NULL,
			username TEXT NOT NULL,
			password_enc TEXT NOT NULL DEFAULT '',
			token_enc TEXT NOT NULL DEFAULT '',
			read_only BOOLEAN NOT NULL DEFAULT TRUE,
			initial_wake_ms BIGINT NOT NULL DEFAULT 30000,
			query_timeout_ms BIGINT NOT NULL DEFAULT 30000,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`CREATE TABLE IF NOT EXISTS lenses (
			id TEXT PRIMARY KEY,
			connection_id TEXT NOT NULL,
			name TEXT NOT NULL,
			database_name TEXT NOT NULL,
			table_name TEXT NOT NULL,
			kind TEXT NOT NULL,
			spec_json TEXT NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`,
		`CREATE INDEX IF NOT EXISTS idx_lenses_connection_id ON lenses (connection_id)`,
		`CREATE TABLE IF NOT EXISTS saved_views (
			id TEXT PRIMARY KEY,
			dataset_id TEXT NOT NULL,
			name TEXT NOT NULL,
			description TEXT NOT NULL DEFAULT '',
			query_mode TEXT NOT NULL,
			query_text TEXT NOT NULL,
			time_range TEXT NOT NULL DEFAULT '1h',
			visual_config TEXT NOT NULL DEFAULT '',
			created_at TIMESTAMPTZ NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS idx_saved_views_dataset_id ON saved_views (dataset_id, updated_at DESC)`,
		`CREATE TABLE IF NOT EXISTS query_audit (
			query_id TEXT PRIMARY KEY,
			connection_id TEXT NOT NULL,
			dataset_id TEXT NOT NULL DEFAULT '',
			principal_id TEXT NOT NULL,
			team TEXT NOT NULL DEFAULT '',
			query_mode TEXT NOT NULL,
			input_query TEXT NOT NULL,
			compiled_sql TEXT NOT NULL,
			risk_level TEXT NOT NULL,
			estimated_bytes BIGINT NOT NULL DEFAULT 0,
			actual_bytes BIGINT NOT NULL DEFAULT 0,
			result_rows BIGINT NOT NULL DEFAULT 0,
			elapsed_ms BIGINT NOT NULL DEFAULT 0,
			status TEXT NOT NULL,
			created_at TIMESTAMPTZ NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS idx_query_audit_created_at ON query_audit (created_at DESC)`,
	}

	return s.pool.withConn(ctx, func(conn *pgx.Conn) error {
		for _, stmt := range stmts {
			if _, err := conn.Exec(ctx, stmt); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) UpsertConnection(ctx context.Context, cfg storage.ConnectionConfig) error {
	epJSON, err := json.Marshal(cfg.Endpoints)
	if err != nil {
		return err
	}
	pwEnc, err := s.box.Encrypt(cfg.Auth.Password)
	if err != nil {
		return err
	}
	tokEnc, err := s.box.Encrypt(cfg.Auth.Token)
	if err != nil {
		return err
	}
	wakeMs := cfg.InitialWakeWait.Milliseconds()
	if wakeMs <= 0 {
		wakeMs = 30000
	}
	timeoutMs := cfg.QueryTimeout.Milliseconds()
	if timeoutMs <= 0 {
		timeoutMs = 30000
	}
	now := time.Now().UTC()

	return s.pool.withConn(ctx, func(conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, `
			INSERT INTO connections (
				id, name, mode, protocol, endpoints_json, database_name,
				username, password_enc, token_enc, read_only,
				initial_wake_ms, query_timeout_ms, updated_at
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
			ON CONFLICT (id) DO UPDATE SET
				name = EXCLUDED.name,
				mode = EXCLUDED.mode,
				protocol = EXCLUDED.protocol,
				endpoints_json = EXCLUDED.endpoints_json,
				database_name = EXCLUDED.database_name,
				username = EXCLUDED.username,
				password_enc = CASE WHEN EXCLUDED.password_enc = '' THEN connections.password_enc ELSE EXCLUDED.password_enc END,
				token_enc = CASE WHEN EXCLUDED.token_enc = '' THEN connections.token_enc ELSE EXCLUDED.token_enc END,
				read_only = EXCLUDED.read_only,
				initial_wake_ms = EXCLUDED.initial_wake_ms,
				query_timeout_ms = EXCLUDED.query_timeout_ms,
				updated_at = EXCLUDED.updated_at
		`,
			cfg.ID, cfg.Name, string(cfg.Mode), cfg.Protocol, string(epJSON), cfg.Database,
			cfg.Auth.Username, pwEnc, tokEnc, cfg.ReadOnly, wakeMs, timeoutMs, now,
		)
		return err
	})
}

func (s *Store) GetConnection(ctx context.Context, id string) (*storage.ConnectionConfig, error) {
	var out storage.ConnectionConfig
	err := s.pool.withConn(ctx, func(conn *pgx.Conn) error {
		row := conn.QueryRow(ctx, `
			SELECT id, name, mode, protocol, endpoints_json, database_name,
			       username, password_enc, token_enc, read_only, initial_wake_ms, query_timeout_ms
			FROM connections WHERE id = $1
		`, id)
		cfg, scanErr := s.scanConnection(row)
		if errors.Is(scanErr, pgx.ErrNoRows) {
			return fmt.Errorf("connection %q not found", id)
		}
		if scanErr != nil {
			return scanErr
		}
		out = cfg
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

func (s *Store) ListConnections(ctx context.Context) ([]storage.ConnectionConfig, error) {
	var list []storage.ConnectionConfig
	err := s.pool.withConn(ctx, func(conn *pgx.Conn) error {
		rows, err := conn.Query(ctx, `
			SELECT id, name, mode, protocol, endpoints_json, database_name,
			       username, password_enc, token_enc, read_only, initial_wake_ms, query_timeout_ms
			FROM connections ORDER BY id ASC
		`)
		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			cfg, scanErr := s.scanConnection(rows)
			if scanErr != nil {
				return scanErr
			}
			list = append(list, cfg)
		}
		return rows.Err()
	})
	return list, err
}

func (s *Store) DeleteConnection(ctx context.Context, id string) error {
	return s.pool.withConn(ctx, func(conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "DELETE FROM connections WHERE id = $1", id)
		return err
	})
}

type rowScanner interface {
	Scan(dest ...any) error
}

func (s *Store) scanConnection(rs rowScanner) (storage.ConnectionConfig, error) {
	var cfg storage.ConnectionConfig
	var mode, epJSON, pwEnc, tokEnc string
	var wakeMs, timeoutMs int64
	if err := rs.Scan(
		&cfg.ID, &cfg.Name, &mode, &cfg.Protocol, &epJSON, &cfg.Database,
		&cfg.Auth.Username, &pwEnc, &tokEnc, &cfg.ReadOnly, &wakeMs, &timeoutMs,
	); err != nil {
		return cfg, err
	}
	cfg.Mode = storage.DeploymentMode(mode)
	_ = json.Unmarshal([]byte(epJSON), &cfg.Endpoints)
	if pw, err := s.box.Decrypt(pwEnc); err == nil {
		cfg.Auth.Password = pw
	}
	if tok, err := s.box.Decrypt(tokEnc); err == nil {
		cfg.Auth.Token = tok
	}
	cfg.InitialWakeWait = time.Duration(wakeMs) * time.Millisecond
	cfg.QueryTimeout = time.Duration(timeoutMs) * time.Millisecond
	return cfg, nil
}

func (s *Store) UpsertLens(ctx context.Context, lens semantic.DatasetLens) error {
	if err := lens.Validate(); err != nil {
		return err
	}
	raw, err := json.Marshal(lens)
	if err != nil {
		return err
	}
	now := time.Now().UTC()

	return s.pool.withConn(ctx, func(conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, `
			INSERT INTO lenses (id, connection_id, name, database_name, table_name, kind, spec_json, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
			ON CONFLICT (id) DO UPDATE SET
				connection_id = EXCLUDED.connection_id,
				name = EXCLUDED.name,
				database_name = EXCLUDED.database_name,
				table_name = EXCLUDED.table_name,
				kind = EXCLUDED.kind,
				spec_json = EXCLUDED.spec_json,
				updated_at = EXCLUDED.updated_at
		`, lens.ID, lens.ConnectionID, lens.Name, lens.Database, lens.Table, string(lens.Kind), string(raw), now)
		return err
	})
}

func (s *Store) GetLens(ctx context.Context, id string) (*semantic.DatasetLens, error) {
	var specJSON string
	err := s.pool.withConn(ctx, func(conn *pgx.Conn) error {
		scanErr := conn.QueryRow(ctx, "SELECT spec_json FROM lenses WHERE id = $1", id).Scan(&specJSON)
		if errors.Is(scanErr, pgx.ErrNoRows) {
			return fmt.Errorf("dataset lens %q not found", id)
		}
		return scanErr
	})
	if err != nil {
		return nil, err
	}
	var lens semantic.DatasetLens
	if err := json.Unmarshal([]byte(specJSON), &lens); err != nil {
		return nil, err
	}
	return &lens, nil
}

func (s *Store) ListLenses(ctx context.Context, connectionID string) ([]semantic.DatasetLens, error) {
	query := "SELECT spec_json FROM lenses ORDER BY name ASC"
	var args []any
	if connectionID != "" {
		query = "SELECT spec_json FROM lenses WHERE connection_id = $1 ORDER BY name ASC"
		args = append(args, connectionID)
	}

	var out []semantic.DatasetLens
	err := s.pool.withConn(ctx, func(conn *pgx.Conn) error {
		rows, err := conn.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			var specJSON string
			if err := rows.Scan(&specJSON); err != nil {
				return err
			}
			var lens semantic.DatasetLens
			if err := json.Unmarshal([]byte(specJSON), &lens); err != nil {
				return err
			}
			out = append(out, lens)
		}
		return rows.Err()
	})
	return out, err
}

func (s *Store) DeleteLens(ctx context.Context, id string) error {
	return s.pool.withConn(ctx, func(conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "DELETE FROM lenses WHERE id = $1", id)
		return err
	})
}

func (s *Store) UpsertSavedView(ctx context.Context, view controlstore.SavedView) error {
	now := time.Now().UTC()
	if view.CreatedAt.IsZero() {
		view.CreatedAt = now
	}
	view.UpdatedAt = now

	return s.pool.withConn(ctx, func(conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, `
			INSERT INTO saved_views (
				id, dataset_id, name, description, query_mode, query_text, time_range, visual_config, created_at, updated_at
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
			ON CONFLICT (id) DO UPDATE SET
				dataset_id = EXCLUDED.dataset_id,
				name = EXCLUDED.name,
				description = EXCLUDED.description,
				query_mode = EXCLUDED.query_mode,
				query_text = EXCLUDED.query_text,
				time_range = EXCLUDED.time_range,
				visual_config = EXCLUDED.visual_config,
				updated_at = EXCLUDED.updated_at
		`,
			view.ID, view.DatasetID, view.Name, view.Description, view.QueryMode, view.QueryText,
			view.TimeRange, view.VisualConfig, view.CreatedAt.UTC(), view.UpdatedAt.UTC(),
		)
		return err
	})
}

func (s *Store) ListSavedViews(ctx context.Context, datasetID string) ([]controlstore.SavedView, error) {
	query := `
		SELECT id, dataset_id, name, description, query_mode, query_text, time_range, visual_config, created_at, updated_at
		FROM saved_views ORDER BY updated_at DESC
	`
	var args []any
	if datasetID != "" {
		query = `
			SELECT id, dataset_id, name, description, query_mode, query_text, time_range, visual_config, created_at, updated_at
			FROM saved_views WHERE dataset_id = $1 ORDER BY updated_at DESC
		`
		args = append(args, datasetID)
	}

	var views []controlstore.SavedView
	err := s.pool.withConn(ctx, func(conn *pgx.Conn) error {
		rows, err := conn.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			var v controlstore.SavedView
			if err := rows.Scan(
				&v.ID, &v.DatasetID, &v.Name, &v.Description, &v.QueryMode,
				&v.QueryText, &v.TimeRange, &v.VisualConfig, &v.CreatedAt, &v.UpdatedAt,
			); err != nil {
				return err
			}
			v.CreatedAt = v.CreatedAt.UTC()
			v.UpdatedAt = v.UpdatedAt.UTC()
			views = append(views, v)
		}
		return rows.Err()
	})
	return views, err
}

func (s *Store) DeleteSavedView(ctx context.Context, id string) error {
	return s.pool.withConn(ctx, func(conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "DELETE FROM saved_views WHERE id = $1", id)
		return err
	})
}

func (s *Store) RecordAudit(ctx context.Context, entry controlstore.AuditEntry) error {
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = time.Now().UTC()
	}

	return s.pool.withConn(ctx, func(conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, `
			INSERT INTO query_audit (
				query_id, connection_id, dataset_id, principal_id, team, query_mode,
				input_query, compiled_sql, risk_level, estimated_bytes, actual_bytes,
				result_rows, elapsed_ms, status, created_at
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
			ON CONFLICT (query_id) DO UPDATE SET
				connection_id = EXCLUDED.connection_id,
				dataset_id = EXCLUDED.dataset_id,
				principal_id = EXCLUDED.principal_id,
				team = EXCLUDED.team,
				query_mode = EXCLUDED.query_mode,
				input_query = EXCLUDED.input_query,
				compiled_sql = EXCLUDED.compiled_sql,
				risk_level = EXCLUDED.risk_level,
				estimated_bytes = EXCLUDED.estimated_bytes,
				actual_bytes = EXCLUDED.actual_bytes,
				result_rows = EXCLUDED.result_rows,
				elapsed_ms = EXCLUDED.elapsed_ms,
				status = EXCLUDED.status,
				created_at = EXCLUDED.created_at
		`,
			entry.QueryID, entry.ConnectionID, entry.DatasetID, entry.PrincipalID, entry.Team,
			entry.QueryMode, entry.InputQuery, entry.CompiledSQL, entry.RiskLevel,
			int64(entry.EstimatedBytes), int64(entry.ActualBytes), int64(entry.ResultRows),
			entry.ElapsedMs, entry.Status, entry.CreatedAt.UTC(),
		)
		return err
	})
}

func (s *Store) ListAudit(ctx context.Context, limit int) ([]controlstore.AuditEntry, error) {
	if limit <= 0 {
		limit = 50
	}

	var out []controlstore.AuditEntry
	err := s.pool.withConn(ctx, func(conn *pgx.Conn) error {
		rows, err := conn.Query(ctx, `
			SELECT query_id, connection_id, dataset_id, principal_id, team, query_mode,
			       input_query, compiled_sql, risk_level, estimated_bytes, actual_bytes,
			       result_rows, elapsed_ms, status, created_at
			FROM query_audit
			ORDER BY created_at DESC
			LIMIT $1
		`, limit)
		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			var e controlstore.AuditEntry
			var est, act, res int64
			if err := rows.Scan(
				&e.QueryID, &e.ConnectionID, &e.DatasetID, &e.PrincipalID, &e.Team, &e.QueryMode,
				&e.InputQuery, &e.CompiledSQL, &e.RiskLevel, &est, &act,
				&res, &e.ElapsedMs, &e.Status, &e.CreatedAt,
			); err != nil {
				return err
			}
			e.EstimatedBytes = uint64(est)
			e.ActualBytes = uint64(act)
			e.ResultRows = uint64(res)
			e.CreatedAt = e.CreatedAt.UTC()
			out = append(out, e)
		}
		return rows.Err()
	})
	return out, err
}

func (s *Store) Close() error {
	return s.pool.close()
}
