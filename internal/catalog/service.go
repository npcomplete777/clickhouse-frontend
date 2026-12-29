package catalog

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/pkg/semantic"
)

// FieldSuggestion represents an index-ranked field suggestion for the query autocomplete bar.
type FieldSuggestion struct {
	Field           string            `json:"field"`
	PhysicalType    string            `json:"physical_type"`
	IndexTier       storage.IndexTier `json:"index_tier"`
	SortingKeyIndex int               `json:"sorting_key_index"`
	SemanticRole    string            `json:"semantic_role,omitempty"`
	Badge           string            `json:"badge"`
	Score           int               `json:"score"`
}

type cachedCatalog struct {
	tables    []storage.TablePhysicalMeta
	fetchedAt time.Time
}

// Service introspects and caches physical ClickHouse table, column, and sorting-key metadata.
type Service struct {
	mu    sync.RWMutex
	cache map[string]cachedCatalog
	ttl   time.Duration
}

func NewService() *Service {
	return &Service{
		cache: make(map[string]cachedCatalog),
		ttl:   30 * time.Second,
	}
}

func (s *Service) ListTables(ctx context.Context, connID string, conn storage.EngineConn, dbFilter string, forceRefresh bool) ([]storage.TablePhysicalMeta, error) {
	cacheKey := connID + "::" + dbFilter
	if !forceRefresh {
		s.mu.RLock()
		entry, ok := s.cache[cacheKey]
		s.mu.RUnlock()
		if ok && time.Since(entry.fetchedAt) < s.ttl {
			return entry.tables, nil
		}
	}

	tables, err := conn.IntrospectCatalog(ctx, dbFilter)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	s.cache[cacheKey] = cachedCatalog{
		tables:    tables,
		fetchedAt: time.Now(),
	}
	s.mu.Unlock()
	return tables, nil
}

func (s *Service) Invalidate(connID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k := range s.cache {
		if strings.HasPrefix(k, connID+"::") {
			delete(s.cache, k)
		}
	}
}

func (s *Service) GetTable(ctx context.Context, connID string, conn storage.EngineConn, database, table string) (*storage.TablePhysicalMeta, error) {
	tables, err := s.ListTables(ctx, connID, conn, database, false)
	if err != nil {
		return nil, err
	}
	for i := range tables {
		if tables[i].Database == database && tables[i].Name == table {
			return &tables[i], nil
		}
	}
	// Retry once bypassing cache in case table was recently created
	tables, err = s.ListTables(ctx, connID, conn, database, true)
	if err != nil {
		return nil, err
	}
	for i := range tables {
		if tables[i].Database == database && tables[i].Name == table {
			return &tables[i], nil
		}
	}
	return nil, fmt.Errorf("table %s.%s not found", database, table)
}

// RankFields builds index-efficiency-ranked autocomplete suggestions for a table and optional lens.
func RankFields(phys *storage.TablePhysicalMeta, lens *semantic.DatasetLens) []FieldSuggestion {
	if phys == nil {
		return nil
	}
	roleByCol := map[string]string{}
	if lens != nil {
		if lens.Fields.Timestamp != "" {
			roleByCol[lens.Fields.Timestamp] = "timestamp"
		}
		if lens.Fields.Service != "" {
			roleByCol[lens.Fields.Service] = "service"
		}
		if lens.Fields.Severity != "" {
			roleByCol[lens.Fields.Severity] = "severity"
		}
		if lens.Fields.Body != "" {
			roleByCol[lens.Fields.Body] = "body"
		}
		if lens.Fields.TraceID != "" {
			roleByCol[lens.Fields.TraceID] = "trace_id"
		}
		if lens.Fields.DurationMs != "" {
			roleByCol[lens.Fields.DurationMs] = "duration_ms"
		}
		if lens.Fields.DurationNs != "" {
			roleByCol[lens.Fields.DurationNs] = "duration_ns"
		}
	}

	out := make([]FieldSuggestion, 0, len(phys.Columns))
	for _, col := range phys.Columns {
		score := 10
		badge := "SCAN"
		switch col.IndexTier {
		case storage.TierPrimaryKeyPrefix:
			score = 100
			badge = "PK #1"
		case storage.TierSortingKey:
			score = 85 - col.SortingKeyIndex
			badge = fmt.Sprintf("PK #%d", col.SortingKeyIndex+1)
		case storage.TierPartitionKey:
			score = 75
			badge = "PART KEY"
		case storage.TierLowCardinality:
			score = 65
			badge = "LOW CARD"
		case storage.TierAttributeBag:
			score = 50
			if col.IsJSON {
				badge = "NATIVE JSON"
			} else {
				badge = "MAP BAG"
			}
		}

		out = append(out, FieldSuggestion{
			Field:           col.Name,
			PhysicalType:    col.Type,
			IndexTier:       col.IndexTier,
			SortingKeyIndex: col.SortingKeyIndex,
			SemanticRole:    roleByCol[col.Name],
			Badge:           badge,
			Score:           score,
		})
	}

	sort.SliceStable(out, func(i, j int) bool {
		return out[i].Score > out[j].Score
	})
	return out
}
