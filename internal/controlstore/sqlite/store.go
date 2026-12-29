package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"

	"github.com/npcomplete777/clickhouse-frontend/internal/controlstore"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/pkg/semantic"
)

// Store implements controlstore.ControlStore backed by pure-Go SQLite (zero CGO).
type Store struct {
	db  *sql.DB
	box *controlstore.SecretBox
}

func Open(dbPath, masterSecret string) (*Store, error) {
	if dbPath != ":memory:" {
		if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
			return nil, fmt.Errorf("mkdir sqlite dir: %w", err)
		}
	}

	dsn := dbPath
	if dbPath != ":memory:" {
		dsn = fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)", dbPath)
	}

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %s: %w", dbPath, err)
	}
	db.SetMaxOpenConns(1) // Serialize writes cleanly for SQLite

	box, err := controlstore.NewSecretBox(masterSecret)
	if err != nil {
		_ = db.Close()
		return nil, err
	}

	s := &Store{db: db, box: box}
	if err := s.migrate(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) migrate() error {
	schema := `
	CREATE TABLE IF NOT EXISTS connections (
		id TEXT PRIMARY KEY,
		name TEXT NOT NULL,
		mode TEXT NOT NULL,
		protocol TEXT NOT NULL,
		endpoints_json TEXT NOT NULL,
		database_name TEXT NOT NULL,
		username TEXT NOT NULL,
		password_enc TEXT NOT NULL DEFAULT '',
		token_enc TEXT NOT NULL DEFAULT '',
		read_only INTEGER NOT NULL DEFAULT 1,
		initial_wake_ms INTEGER NOT NULL DEFAULT 30000,
		query_timeout_ms INTEGER NOT NULL DEFAULT 30000,
		updated_at TEXT NOT NULL
	);

	CREATE TABLE IF NOT EXISTS dataset_lenses (
		id TEXT PRIMARY KEY,
		connection_id TEXT NOT NULL,
		name TEXT NOT NULL,
		database_name TEXT NOT NULL,
		table_name TEXT NOT NULL,
		kind TEXT NOT NULL,
		spec_json TEXT NOT NULL,
		updated_at TEXT NOT NULL
	);

	CREATE TABLE IF NOT EXISTS saved_views (
		id TEXT PRIMARY KEY,
		dataset_id TEXT NOT NULL,
		name TEXT NOT NULL,
		description TEXT NOT NULL DEFAULT '',
		query_mode TEXT NOT NULL,
		query_text TEXT NOT NULL,
		time_range TEXT NOT NULL DEFAULT '1h',
		visual_config TEXT NOT NULL DEFAULT '',
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL
	);

	CREATE TABLE IF NOT EXISTS query_audit_log (
		query_id TEXT PRIMARY KEY,
		connection_id TEXT NOT NULL,
		dataset_id TEXT NOT NULL DEFAULT '',
		principal_id TEXT NOT NULL,
		team TEXT NOT NULL DEFAULT '',
		query_mode TEXT NOT NULL,
		input_query TEXT NOT NULL,
		compiled_sql TEXT NOT NULL,
		risk_level TEXT NOT NULL,
		estimated_bytes INTEGER NOT NULL DEFAULT 0,
		actual_bytes INTEGER NOT NULL DEFAULT 0,
		result_rows INTEGER NOT NULL DEFAULT 0,
		elapsed_ms INTEGER NOT NULL DEFAULT 0,
		status TEXT NOT NULL,
		created_at TEXT NOT NULL
	);
	`
	_, err := s.db.Exec(schema)
	return err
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
	ro := 0
	if cfg.ReadOnly {
		ro = 1
	}
	wakeMs := cfg.InitialWakeWait.Milliseconds()
	if wakeMs <= 0 {
		wakeMs = 30000
	}
	timeoutMs := cfg.QueryTimeout.Milliseconds()
	if timeoutMs <= 0 {
		timeoutMs = 30000
	}

	_, err = s.db.ExecContext(ctx, `
		INSERT INTO connections (
			id, name, mode, protocol, endpoints_json, database_name,
			username, password_enc, token_enc, read_only,
			initial_wake_ms, query_timeout_ms, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			name = excluded.name,
			mode = excluded.mode,
			protocol = excluded.protocol,
			endpoints_json = excluded.endpoints_json,
			database_name = excluded.database_name,
			username = excluded.username,
			password_enc = CASE WHEN excluded.password_enc = '' THEN connections.password_enc ELSE excluded.password_enc END,
			token_enc = CASE WHEN excluded.token_enc = '' THEN connections.token_enc ELSE excluded.token_enc END,
			read_only = excluded.read_only,
			initial_wake_ms = excluded.initial_wake_ms,
			query_timeout_ms = excluded.query_timeout_ms,
			updated_at = excluded.updated_at
	`,
		cfg.ID, cfg.Name, string(cfg.Mode), cfg.Protocol, string(epJSON), cfg.Database,
		cfg.Auth.Username, pwEnc, tokEnc, ro, wakeMs, timeoutMs, time.Now().UTC().Format(time.RFC3339),
	)
	return err
}

func (s *Store) GetConnection(ctx context.Context, id string) (*storage.ConnectionConfig, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, name, mode, protocol, endpoints_json, database_name,
		       username, password_enc, token_enc, read_only, initial_wake_ms, query_timeout_ms
		FROM connections WHERE id = ?
	`, id)
	cfg, err := s.scanConnection(row)
	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("connection %q not found", id)
	}
	if err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (s *Store) ListConnections(ctx context.Context) ([]storage.ConnectionConfig, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, name, mode, protocol, endpoints_json, database_name,
		       username, password_enc, token_enc, read_only, initial_wake_ms, query_timeout_ms
		FROM connections ORDER BY id ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []storage.ConnectionConfig
	for rows.Next() {
		cfg, err := s.scanConnection(rows)
		if err != nil {
			return nil, err
		}
		list = append(list, cfg)
	}
	return list, rows.Err()
}

func (s *Store) DeleteConnection(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM connections WHERE id = ?", id)
	return err
}

type rowScanner interface {
	Scan(dest ...any) error
}

func (s *Store) scanConnection(rs rowScanner) (storage.ConnectionConfig, error) {
	var cfg storage.ConnectionConfig
	var mode, epJSON, pwEnc, tokEnc string
	var ro int
	var wakeMs, timeoutMs int64
	if err := rs.Scan(
		&cfg.ID, &cfg.Name, &mode, &cfg.Protocol, &epJSON, &cfg.Database,
		&cfg.Auth.Username, &pwEnc, &tokEnc, &ro, &wakeMs, &timeoutMs,
	); err != nil {
		return cfg, err
	}
	cfg.Mode = storage.DeploymentMode(mode)
	_ = json.Unmarshal([]byte(epJSON), &cfg.Endpoints)
	pw, err := s.box.Decrypt(pwEnc)
	if err == nil {
		cfg.Auth.Password = pw
	}
	tok, err := s.box.Decrypt(tokEnc)
	if err == nil {
		cfg.Auth.Token = tok
	}
	cfg.ReadOnly = ro == 1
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
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO dataset_lenses (id, connection_id, name, database_name, table_name, kind, spec_json, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			connection_id = excluded.connection_id,
			name = excluded.name,
			database_name = excluded.database_name,
			table_name = excluded.table_name,
			kind = excluded.kind,
			spec_json = excluded.spec_json,
			updated_at = excluded.updated_at
	`, lens.ID, lens.ConnectionID, lens.Name, lens.Database, lens.Table, string(lens.Kind), string(raw), time.Now().UTC().Format(time.RFC3339))
	return err
}

func (s *Store) GetLens(ctx context.Context, id string) (*semantic.DatasetLens, error) {
	var specJSON string
	err := s.db.QueryRowContext(ctx, "SELECT spec_json FROM dataset_lenses WHERE id = ?", id).Scan(&specJSON)
	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("dataset lens %q not found", id)
	}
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
	query := "SELECT spec_json FROM dataset_lenses ORDER BY name ASC"
	var args []any
	if connectionID != "" {
		query = "SELECT spec_json FROM dataset_lenses WHERE connection_id = ? ORDER BY name ASC"
		args = append(args, connectionID)
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []semantic.DatasetLens
	for rows.Next() {
		var specJSON string
		if err := rows.Scan(&specJSON); err != nil {
			return nil, err
		}
		var lens semantic.DatasetLens
		if err := json.Unmarshal([]byte(specJSON), &lens); err != nil {
			return nil, err
		}
		out = append(out, lens)
	}
	return out, rows.Err()
}

func (s *Store) DeleteLens(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM dataset_lenses WHERE id = ?", id)
	return err
}

func (s *Store) UpsertSavedView(ctx context.Context, view controlstore.SavedView) error {
	now := time.Now().UTC()
	if view.CreatedAt.IsZero() {
		view.CreatedAt = now
	}
	view.UpdatedAt = now
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO saved_views (
			id, dataset_id, name, description, query_mode, query_text, time_range, visual_config, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			dataset_id = excluded.dataset_id,
			name = excluded.name,
			description = excluded.description,
			query_mode = excluded.query_mode,
			query_text = excluded.query_text,
			time_range = excluded.time_range,
			visual_config = excluded.visual_config,
			updated_at = excluded.updated_at
	`,
		view.ID, view.DatasetID, view.Name, view.Description, view.QueryMode, view.QueryText,
		view.TimeRange, view.VisualConfig, view.CreatedAt.Format(time.RFC3339), view.UpdatedAt.Format(time.RFC3339),
	)
	return err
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
			FROM saved_views WHERE dataset_id = ? ORDER BY updated_at DESC
		`
		args = append(args, datasetID)
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var views []controlstore.SavedView
	for rows.Next() {
		var v controlstore.SavedView
		var createdStr, updatedStr string
		if err := rows.Scan(
			&v.ID, &v.DatasetID, &v.Name, &v.Description, &v.QueryMode,
			&v.QueryText, &v.TimeRange, &v.VisualConfig, &createdStr, &updatedStr,
		); err != nil {
			return nil, err
		}
		v.CreatedAt, _ = time.Parse(time.RFC3339, createdStr)
		v.UpdatedAt, _ = time.Parse(time.RFC3339, updatedStr)
		views = append(views, v)
	}
	return views, rows.Err()
}

func (s *Store) DeleteSavedView(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM saved_views WHERE id = ?", id)
	return err
}

func (s *Store) RecordAudit(ctx context.Context, entry controlstore.AuditEntry) error {
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = time.Now().UTC()
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT OR REPLACE INTO query_audit_log (
			query_id, connection_id, dataset_id, principal_id, team, query_mode,
			input_query, compiled_sql, risk_level, estimated_bytes, actual_bytes,
			result_rows, elapsed_ms, status, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`,
		entry.QueryID, entry.ConnectionID, entry.DatasetID, entry.PrincipalID, entry.Team,
		entry.QueryMode, entry.InputQuery, entry.CompiledSQL, entry.RiskLevel,
		int64(entry.EstimatedBytes), int64(entry.ActualBytes), int64(entry.ResultRows),
		entry.ElapsedMs, entry.Status, entry.CreatedAt.Format(time.RFC3339Nano),
	)
	return err
}

func (s *Store) ListAudit(ctx context.Context, limit int) ([]controlstore.AuditEntry, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT query_id, connection_id, dataset_id, principal_id, team, query_mode,
		       input_query, compiled_sql, risk_level, estimated_bytes, actual_bytes,
		       result_rows, elapsed_ms, status, created_at
		FROM query_audit_log
		ORDER BY created_at DESC
		LIMIT ?
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []controlstore.AuditEntry
	for rows.Next() {
		var e controlstore.AuditEntry
		var est, act, res int64
		var createdStr string
		if err := rows.Scan(
			&e.QueryID, &e.ConnectionID, &e.DatasetID, &e.PrincipalID, &e.Team, &e.QueryMode,
			&e.InputQuery, &e.CompiledSQL, &e.RiskLevel, &est, &act,
			&res, &e.ElapsedMs, &e.Status, &createdStr,
		); err != nil {
			return nil, err
		}
		e.EstimatedBytes = uint64(est)
		e.ActualBytes = uint64(act)
		e.ResultRows = uint64(res)
		e.CreatedAt, _ = time.Parse(time.RFC3339Nano, createdStr)
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) Close() error {
	return s.db.Close()
}
