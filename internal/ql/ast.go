package ql

import "time"

// QueryMode specifies which query dialect the user submitted.
type QueryMode string

const (
	ModePiped  QueryMode = "piped"
	ModeRawSQL QueryMode = "sql"
	ModePromQL QueryMode = "promql"
)

// QueryInput represents a bi-directional query payload from the Workbench UI or MCP agent.
type QueryInput struct {
	Mode      QueryMode    `json:"mode"`
	Query     string       `json:"query"`
	Chips     []FilterChip `json:"chips,omitempty"`
	StartTime time.Time    `json:"start_time,omitempty"`
	EndTime   time.Time    `json:"end_time,omitempty"`
	Limit     int          `json:"limit,omitempty"`
}

// FilterChip represents a visual structured filter pill synchronized with `| where` AST clauses.
type FilterChip struct {
	ID      string   `json:"id"`
	Field   string   `json:"field"`
	Op      string   `json:"op"` // "==", "!=", ">", ">=", "<", "<=", "contains", "!contains", "startsWith", "in", "is null", "is not null"
	Value   string   `json:"value"`
	Values  []string `json:"values,omitempty"`
	Enabled bool     `json:"enabled"`
}

// PipelineAST is the shared abstract syntax tree for Granule's piped query language.
type PipelineAST struct {
	Source string  `json:"source"`
	Stages []Stage `json:"stages"`
}

// StageKind identifies a pipeline stage operator.
type StageKind string

const (
	StageWhere     StageKind = "where"
	StageSearch    StageKind = "search"
	StageJoin      StageKind = "join"
	StageExtend    StageKind = "extend"
	StageProject   StageKind = "project"
	StageSummarize StageKind = "summarize"
	StageSort      StageKind = "sort"
	StageLimit     StageKind = "limit"
)

type Stage struct {
	Kind      StageKind       `json:"kind"`
	Where     *WhereStage     `json:"where,omitempty"`
	Search    *SearchStage    `json:"search,omitempty"`
	Join      *JoinStage      `json:"join,omitempty"`
	Extend    *ExtendStage    `json:"extend,omitempty"`
	Project   *ProjectStage   `json:"project,omitempty"`
	Summarize *SummarizeStage `json:"summarize,omitempty"`
	Sort      *SortStage      `json:"sort,omitempty"`
	Limit     *LimitStage     `json:"limit,omitempty"`
}

type WhereStage struct {
	Expr Expr `json:"expr"`
}

type SearchStage struct {
	Term string `json:"term"`
}

type JoinStage struct {
	Kind        string `json:"kind"`
	TargetTable string `json:"target_table"`
	LeftField   string `json:"left_field"`
	RightField  string `json:"right_field"`
}

type ExtendStage struct {
	Assignments []Assignment `json:"assignments"`
}

type Assignment struct {
	Alias string `json:"alias"`
	Expr  Expr   `json:"expr"`
}

type ProjectStage struct {
	Fields []ProjectionField `json:"fields"`
}

type ProjectionField struct {
	Alias string `json:"alias,omitempty"`
	Expr  Expr   `json:"expr"`
}

type SummarizeStage struct {
	Aggs []AggSpec   `json:"aggs"`
	By   []GroupSpec `json:"by,omitempty"`
}

type AggSpec struct {
	Alias    string  `json:"alias"`
	Func     string  `json:"func"`               // count, countIf, sum, sumIf, avg, avgIf, min, max, uniq, count_distinct, quantile, p50, p90, p95, p99, argMax, argMin
	Quantile float64 `json:"quantile,omitempty"` // e.g. 0.99 for quantile(0.99)(col)
	Args     []Expr  `json:"args,omitempty"`
}

type GroupSpec struct {
	Alias       string `json:"alias,omitempty"`
	Expr        Expr   `json:"expr"`
	BinInterval string `json:"bin_interval,omitempty"` // e.g., "1m", "5m", "1h" when bin(ts, 1m) is used
}

type SortStage struct {
	Order []SortSpec `json:"order"`
}

type SortSpec struct {
	Field string `json:"field"`
	Desc  bool   `json:"desc"`
}

type LimitStage struct {
	Count int `json:"count"`
}

// ExprKind distinguishes AST expression nodes.
type ExprKind string

const (
	ExprIdent    ExprKind = "ident"
	ExprString   ExprKind = "string"
	ExprNumber   ExprKind = "number"
	ExprBool     ExprKind = "bool"
	ExprDuration ExprKind = "duration"
	ExprBinary   ExprKind = "binary"
	ExprUnary    ExprKind = "unary"
	ExprIn       ExprKind = "in"
	ExprCall     ExprKind = "call"
)

type Expr struct {
	Kind   ExprKind `json:"kind"`
	Ident  string   `json:"ident,omitempty"`
	Str    string   `json:"str,omitempty"`
	Num    float64  `json:"num,omitempty"`
	RawNum string   `json:"raw_num,omitempty"`
	Bool   bool     `json:"bool,omitempty"`
	Op     string   `json:"op,omitempty"`
	Left   *Expr    `json:"left,omitempty"`
	Right  *Expr    `json:"right,omitempty"`
	List   []Expr   `json:"list,omitempty"`
	Func   string   `json:"func,omitempty"`
	Args   []Expr   `json:"args,omitempty"`
}
