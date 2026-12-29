package storage

import "time"

// IndexTier classifies how efficiently ClickHouse can filter on a column.
type IndexTier string

const (
	TierPrimaryKeyPrefix IndexTier = "pk_prefix"       // First column in ORDER BY / PRIMARY KEY (binary search)
	TierSortingKey       IndexTier = "sorting_key"     // Subsequent column in ORDER BY (generic exclusion search)
	TierPartitionKey     IndexTier = "partition_key"   // Partition pruning key
	TierLowCardinality   IndexTier = "low_cardinality" // Dictionary-encoded column (fast PREWHERE)
	TierAttributeBag     IndexTier = "attribute_bag"   // Native JSON or Map dynamic bag
	TierUnindexed        IndexTier = "unindexed"       // Full column scan if filtered alone
)

// ColumnPhysicalMeta describes a physical column from system.columns & system.parts_columns.
type ColumnPhysicalMeta struct {
	Name              string    `json:"name"`
	Type              string    `json:"type"`
	DefaultKind       string    `json:"default_kind,omitempty"`
	Comment           string    `json:"comment,omitempty"`
	IsInPartitionKey  bool      `json:"is_in_partition_key"`
	IsInSortingKey    bool      `json:"is_in_sorting_key"`
	IsInPrimaryKey    bool      `json:"is_in_primary_key"`
	SortingKeyIndex   int       `json:"sorting_key_index"` // 0-based position in ORDER BY, -1 if not in sorting key
	IsLowCardinality  bool      `json:"is_low_cardinality"`
	IsJSON            bool      `json:"is_json"`
	IsMap             bool      `json:"is_map"`
	CompressedBytes   uint64    `json:"compressed_bytes"`
	UncompressedBytes uint64    `json:"uncompressed_bytes"`
	IndexTier         IndexTier `json:"index_tier"`
}

// TablePhysicalMeta captures physical storage, indexing, and size metadata from system.tables & system.parts.
type TablePhysicalMeta struct {
	Database          string               `json:"database"`
	Name              string               `json:"name"`
	Engine            string               `json:"engine"`
	PartitionKey      string               `json:"partition_key"`
	SortingKey        string               `json:"sorting_key"`
	PrimaryKey        string               `json:"primary_key"`
	SortingKeyColumns []string             `json:"sorting_key_columns"`
	TotalRows         uint64               `json:"total_rows"`
	TotalBytes        uint64               `json:"total_bytes"`        // Compressed bytes on disk
	UncompressedBytes uint64               `json:"uncompressed_bytes"` // Uncompressed bytes
	TotalMarks        uint64               `json:"total_marks"`        // Total granules across active parts
	ActiveParts       uint64               `json:"active_parts"`
	Columns           []ColumnPhysicalMeta `json:"columns"`
}

// BytesPerGranule estimates average uncompressed/scanned bytes per MergeTree mark/granule.
func (t *TablePhysicalMeta) BytesPerGranule() uint64 {
	baseBytes := t.UncompressedBytes
	if baseBytes == 0 {
		baseBytes = t.TotalBytes
	}
	if t.TotalMarks > 0 && baseBytes > 0 {
		bpg := baseBytes / t.TotalMarks
		if bpg > 0 {
			return bpg
		}
	}
	if t.TotalRows > 0 && baseBytes > 0 {
		// Default ClickHouse index_granularity is 8192 rows
		bytesPerRow := baseBytes / t.TotalRows
		if bytesPerRow == 0 {
			bytesPerRow = 128
		}
		return bytesPerRow * 8192
	}
	return 65536
}

// ExplainIndexUsage represents an entry in ClickHouse's EXPLAIN indexes = 1, json = 1 output.
type ExplainIndexUsage struct {
	Type             string   `json:"Type"`
	Keys             []string `json:"Keys,omitempty"`
	Condition        string   `json:"Condition,omitempty"`
	SearchAlgorithm  string   `json:"Search Algorithm,omitempty"`
	InitialParts     uint64   `json:"Initial Parts"`
	SelectedParts    uint64   `json:"Selected Parts"`
	InitialGranules  uint64   `json:"Initial Granules"`
	SelectedGranules uint64   `json:"Selected Granules"`
}

// PreflightPlan summarizes the physical scan plan returned by ClickHouse EXPLAIN indexes = 1, json = 1.
type PreflightPlan struct {
	RawJSON          string              `json:"raw_json"`
	TablesScanned    []string            `json:"tables_scanned"`
	Indexes          []ExplainIndexUsage `json:"indexes"`
	InitialParts     uint64              `json:"initial_parts"`
	SelectedParts    uint64              `json:"selected_parts"`
	InitialGranules  uint64              `json:"initial_granules"`
	SelectedGranules uint64              `json:"selected_granules"`
	PrimaryKeyHit    bool                `json:"primary_key_hit"`
	PartitionHit     bool                `json:"partition_hit"`
	SearchAlgorithm  string              `json:"search_algorithm,omitempty"`
	KeyCondition     string              `json:"key_condition,omitempty"`
	ExplainLatency   time.Duration       `json:"explain_latency_ns"`
}
