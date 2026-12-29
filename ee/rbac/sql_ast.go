package rbac

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
)

type tokenKind uint8

const (
	tokIdent tokenKind = iota + 1
	tokQuotedIdent
	tokString
	tokNumber
	tokLParen
	tokRParen
	tokComma
	tokDot
	tokSemicolon
	tokSymbol
)

type sqlToken struct {
	kind  tokenKind
	raw   string
	val   string
	start int
	end   int
}

func (t sqlToken) isIdentLike() bool {
	return t.kind == tokIdent || t.kind == tokQuotedIdent
}

func (t sqlToken) isKeyword(kw string) bool {
	return t.kind == tokIdent && strings.EqualFold(t.val, kw)
}

type bytePatch struct {
	start       int
	end         int
	replacement string
}

// Blocked ClickHouse table functions and external/dictionary side-channel functions.
var blockedClickHouseFunctions = map[string]bool{
	"remote":                  true,
	"remotesecure":            true,
	"url":                     true,
	"urlcluster":              true,
	"file":                    true,
	"filecluster":             true,
	"s3":                      true,
	"s3cluster":               true,
	"cosn":                    true,
	"oss":                     true,
	"gcs":                     true,
	"hdfs":                    true,
	"hdfscluster":             true,
	"azureblobstorage":        true,
	"azureblobstoragecluster": true,
	"mysql":                   true,
	"postgresql":              true,
	"jdbc":                    true,
	"odbc":                    true,
	"sqlite":                  true,
	"mongodb":                 true,
	"redis":                   true,
	"input":                   true,
	"executable":              true,
	"executablepool":          true,
	"merge":                   true,
	"cluster":                 true,
	"clusterallreplicas":      true,
	"dictionary":              true,
	"loop":                    true,
	"view":                    true,
	"viewifpermitted":         true,
	"identifier":              true,
	"dicthas":                 true,
}

func isBlockedClickHouseFunction(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	if blockedClickHouseFunctions[lower] {
		return true
	}
	if strings.HasPrefix(lower, "dictget") || strings.HasPrefix(lower, "joinget") {
		return true
	}
	return false
}

// Keywords that cannot serve as an implicit unquoted table alias immediately after FROM/JOIN <table_ref>.
var reservedAfterTableKeywords = map[string]bool{
	"AS":        true,
	"FINAL":     true,
	"SAMPLE":    true,
	"ARRAY":     true,
	"GLOBAL":    true,
	"LOCAL":     true,
	"ANY":       true,
	"ALL":       true,
	"ASOF":      true,
	"INNER":     true,
	"LEFT":      true,
	"RIGHT":     true,
	"FULL":      true,
	"CROSS":     true,
	"OUTER":     true,
	"SEMI":      true,
	"ANTI":      true,
	"PASTE":     true,
	"NATURAL":   true,
	"JOIN":      true,
	"ON":        true,
	"USING":     true,
	"PREWHERE":  true,
	"WHERE":     true,
	"GROUP":     true,
	"HAVING":    true,
	"WINDOW":    true,
	"QUALIFY":   true,
	"ORDER":     true,
	"LIMIT":     true,
	"OFFSET":    true,
	"FETCH":     true,
	"SETTINGS":  true,
	"FORMAT":    true,
	"INTO":      true,
	"UNION":     true,
	"INTERSECT": true,
	"EXCEPT":    true,
	"SELECT":    true,
	"WITH":      true,
}

func isReservedAfterTable(word string) bool {
	return reservedAfterTableKeywords[strings.ToUpper(word)]
}

var postFromClauseKeywords = map[string]bool{
	"PREWHERE":  true,
	"WHERE":     true,
	"GROUP":     true,
	"HAVING":    true,
	"WINDOW":    true,
	"QUALIFY":   true,
	"ORDER":     true,
	"LIMIT":     true,
	"OFFSET":    true,
	"FETCH":     true,
	"SETTINGS":  true,
	"FORMAT":    true,
	"INTO":      true,
	"UNION":     true,
	"INTERSECT": true,
	"EXCEPT":    true,
}

func isPostFromClauseToken(t sqlToken) bool {
	return t.kind == tokIdent && postFromClauseKeywords[strings.ToUpper(t.val)]
}

var joinModifierKeywords = map[string]bool{
	"GLOBAL":  true,
	"LOCAL":   true,
	"ANY":     true,
	"ALL":     true,
	"ASOF":    true,
	"INNER":   true,
	"LEFT":    true,
	"RIGHT":   true,
	"FULL":    true,
	"CROSS":   true,
	"OUTER":   true,
	"SEMI":    true,
	"ANTI":    true,
	"PASTE":   true,
	"NATURAL": true,
}

func isJoinStartToken(t sqlToken) bool {
	if t.kind != tokIdent {
		return false
	}
	u := strings.ToUpper(t.val)
	return u == "JOIN" || u == "ARRAY" || joinModifierKeywords[u]
}

// RewriteGovernedSQL implements plugin.SQLPolicyRewriter. It tokenizes ClickHouse SQL,
// blocks multi-statement / DDL / DML / SSRF / LFI / remote / merge / system catalog escape
// vectors, tracks CTE scopes, and recursively rewrites every physical table reference across
// CTEs, derived subqueries, JOINs, EXISTS, IN, scalar subqueries, and UNION/INTERSECT/EXCEPT
// branches into governed PREWHERE + PII-masked inline views.
func (m *EnterprisePolicyMutator) RewriteGovernedSQL(
	_ context.Context,
	p plugin.Principal,
	defaultDB string,
	sql string,
	resolveSchema plugin.SchemaResolver,
) (string, []string, error) {
	tokens, err := tokenizeSQL(sql)
	if err != nil {
		return "", nil, err
	}
	if len(tokens) == 0 {
		return "", nil, fmt.Errorf("rbac sql error: SQL query is empty")
	}

	var patches []bytePatch

	// 1. Reject multi-statement queries (; with any trailing tokens); strip a single trailing semicolon.
	for i, tok := range tokens {
		if tok.kind == tokSemicolon {
			if i != len(tokens)-1 {
				return "", nil, fmt.Errorf("rbac policy denied: multi-statement SQL queries are prohibited")
			}
			patches = append(patches, bytePatch{
				start:       tok.start,
				end:         tok.end,
				replacement: "",
			})
			tokens = tokens[:len(tokens)-1]
			break
		}
	}
	if len(tokens) == 0 {
		return "", nil, fmt.Errorf("rbac sql error: SQL query is empty")
	}

	// 2. Precompute balanced parentheses map.
	matchParen := make(map[int]int)
	var stack []int
	for i, tok := range tokens {
		switch tok.kind {
		case tokLParen:
			stack = append(stack, i)
		case tokRParen:
			if len(stack) == 0 {
				return "", nil, fmt.Errorf("rbac sql syntax error: unexpected closing parenthesis ')'")
			}
			openIdx := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			matchParen[openIdx] = i
		}
	}
	if len(stack) > 0 {
		return "", nil, fmt.Errorf("rbac sql syntax error: unclosed parenthesis '('")
	}

	// 3. Global token scan for dangerous ClickHouse functions and INTO OUTFILE.
	for i := 0; i < len(tokens); i++ {
		if tokens[i].isKeyword("INTO") && i+1 < len(tokens) && tokens[i+1].isKeyword("OUTFILE") {
			return "", nil, fmt.Errorf("rbac policy denied: INTO OUTFILE exfiltration is prohibited")
		}
		if tokens[i].isIdentLike() && i+1 < len(tokens) && tokens[i+1].kind == tokLParen {
			if isBlockedClickHouseFunction(tokens[i].val) {
				return "", nil, fmt.Errorf("rbac policy denied: dangerous ClickHouse function %q is prohibited", tokens[i].val)
			}
		}
	}

	// 4. Verify top-level statement is a read-only SELECT or WITH query.
	firstIdx := 0
	for firstIdx < len(tokens) && tokens[firstIdx].kind == tokLParen {
		firstIdx++
	}
	if firstIdx >= len(tokens) {
		return "", nil, fmt.Errorf("rbac sql syntax error: empty parenthesized query")
	}
	if !tokens[firstIdx].isKeyword("SELECT") && !tokens[firstIdx].isKeyword("WITH") {
		return "", nil, fmt.Errorf(
			"rbac policy denied: statement %q is prohibited; only SELECT and WITH read queries are permitted",
			tokens[firstIdx].val,
		)
	}

	upperRaw := strings.ToUpper(sql)
	usesNumericAgg := strings.Contains(upperRaw, "SUM(") ||
		strings.Contains(upperRaw, "AVG(") ||
		strings.Contains(upperRaw, "QUANTILE")

	rw := &sqlASTRewriter{
		mutator:        m,
		principal:      p,
		defaultDB:      strings.Trim(strings.TrimSpace(defaultDB), "`\""),
		rawSQL:         sql,
		tokens:         tokens,
		matchParen:     matchParen,
		resolveSchema:  resolveSchema,
		usesNumericAgg: usesNumericAgg,
		patches:        patches,
		ruleSeen:       make(map[string]bool),
	}

	if err := rw.rewriteQueryExpr(0, len(tokens), map[string]bool{}); err != nil {
		return "", nil, err
	}

	rewritten, err := applyDisjointPatches(sql, rw.patches)
	if err != nil {
		return "", nil, err
	}
	return strings.TrimSpace(rewritten), rw.appliedRules, nil
}

type sqlASTRewriter struct {
	mutator        *EnterprisePolicyMutator
	principal      plugin.Principal
	defaultDB      string
	rawSQL         string
	tokens         []sqlToken
	matchParen     map[int]int
	resolveSchema  plugin.SchemaResolver
	usesNumericAgg bool

	patches      []bytePatch
	appliedRules []string
	ruleSeen     map[string]bool
}

func (rw *sqlASTRewriter) recordRule(r string) {
	if r != "" && !rw.ruleSeen[r] {
		rw.ruleSeen[r] = true
		rw.appliedRules = append(rw.appliedRules, r)
	}
}

func cloneCTEs(src map[string]bool) map[string]bool {
	dst := make(map[string]bool, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

// rewriteQueryExpr splits top-level UNION / INTERSECT / EXCEPT branches and rewrites each branch.
func (rw *sqlASTRewriter) rewriteQueryExpr(lo, hi int, outerCTEs map[string]bool) error {
	if lo >= hi {
		return fmt.Errorf("rbac sql syntax error: empty query expression")
	}

	type tokenRange struct{ lo, hi int }
	var branches []tokenRange

	branchStart := lo
	for i := lo; i < hi; {
		tok := rw.tokens[i]
		if tok.kind == tokLParen {
			i = rw.matchParen[i] + 1
			continue
		}
		if tok.isKeyword("UNION") || tok.isKeyword("INTERSECT") || tok.isKeyword("EXCEPT") {
			if i == branchStart {
				return fmt.Errorf("rbac sql syntax error: unexpected set operator %q", tok.val)
			}
			branches = append(branches, tokenRange{lo: branchStart, hi: i})
			i++
			if i < hi && (rw.tokens[i].isKeyword("ALL") || rw.tokens[i].isKeyword("DISTINCT")) {
				i++
			}
			branchStart = i
			continue
		}
		i++
	}
	if branchStart >= hi {
		return fmt.Errorf("rbac sql syntax error: missing query branch after set operator")
	}
	branches = append(branches, tokenRange{lo: branchStart, hi: hi})

	for _, b := range branches {
		if err := rw.rewriteQueryBranch(b.lo, b.hi, cloneCTEs(outerCTEs)); err != nil {
			return err
		}
	}
	return nil
}

func (rw *sqlASTRewriter) rewriteQueryBranch(lo, hi int, scopeCTEs map[string]bool) error {
	if lo >= hi {
		return fmt.Errorf("rbac sql syntax error: empty query branch")
	}

	if rw.tokens[lo].isKeyword("TABLE") {
		return fmt.Errorf("rbac policy denied: TABLE shorthand syntax is prohibited; use SELECT ... FROM")
	}

	// Parenthesized query branch, e.g. (SELECT * FROM ...) ORDER BY ... LIMIT ...
	if rw.tokens[lo].kind == tokLParen {
		closeIdx := rw.matchParen[lo]
		if err := rw.rewriteQueryExpr(lo+1, closeIdx, cloneCTEs(scopeCTEs)); err != nil {
			return err
		}
		if closeIdx+1 < hi {
			if err := rw.scanExprRange(closeIdx+1, hi, scopeCTEs); err != nil {
				return err
			}
		}
		return nil
	}

	cur := lo
	if rw.tokens[cur].isKeyword("WITH") {
		cur++
		if cur < hi && rw.tokens[cur].isKeyword("RECURSIVE") {
			cur++
		}
		nextCur, err := rw.parseWithClause(cur, hi, scopeCTEs)
		if err != nil {
			return err
		}
		cur = nextCur
	}

	if cur >= hi || !rw.tokens[cur].isKeyword("SELECT") {
		got := "EOF"
		if cur < hi {
			got = rw.tokens[cur].val
		}
		return fmt.Errorf("rbac policy denied: expected SELECT query branch, found %q", got)
	}

	return rw.rewriteSelectBlock(cur, hi, scopeCTEs)
}

// parseWithClause parses comma-separated CTEs and ClickHouse expression aliases up to the main SELECT keyword.
func (rw *sqlASTRewriter) parseWithClause(lo, hi int, scopeCTEs map[string]bool) (int, error) {
	itemStart := lo
	for i := lo; i < hi; {
		tok := rw.tokens[i]
		if tok.kind == tokLParen {
			i = rw.matchParen[i] + 1
			continue
		}
		if tok.kind == tokComma {
			if err := rw.processWithItem(itemStart, i, scopeCTEs); err != nil {
				return 0, err
			}
			i++
			itemStart = i
			continue
		}
		if tok.isKeyword("SELECT") {
			if err := rw.processWithItem(itemStart, i, scopeCTEs); err != nil {
				return 0, err
			}
			return i, nil
		}
		i++
	}
	return 0, fmt.Errorf("rbac sql syntax error: WITH clause missing subsequent SELECT")
}

func (rw *sqlASTRewriter) processWithItem(lo, hi int, scopeCTEs map[string]bool) error {
	if lo >= hi {
		return fmt.Errorf("rbac sql syntax error: empty WITH item")
	}

	// Check for Table CTE pattern: <cte_name> [(col, ...)] AS [[NOT] MATERIALIZED] (<query>)
	if rw.tokens[lo].isIdentLike() {
		cteName := rw.tokens[lo].val
		p := lo + 1
		// Optional CTE column list: WITH cte (a, b) AS (...)
		if p < hi && rw.tokens[p].kind == tokLParen {
			afterCols := rw.matchParen[p] + 1
			if afterCols < hi && rw.tokens[afterCols].isKeyword("AS") {
				p = afterCols
			}
		}
		if p < hi && rw.tokens[p].isKeyword("AS") {
			p++
			if p < hi && rw.tokens[p].isKeyword("NOT") {
				p++
			}
			if p < hi && rw.tokens[p].isKeyword("MATERIALIZED") {
				p++
			}
			if p < hi && rw.tokens[p].kind == tokLParen && rw.matchParen[p] == hi-1 {
				if rw.looksLikeSubquery(p+1, hi-1) {
					// Rewrite the CTE body BEFORE adding cteName to scopeCTEs so table-shadowing
					// CTEs like `WITH orders_wide AS (SELECT * FROM commerce.orders_wide)` or
					// `WITH orders_wide AS (SELECT * FROM orders_wide)` always govern the physical table!
					if err := rw.rewriteQueryExpr(p+1, hi-1, cloneCTEs(scopeCTEs)); err != nil {
						return err
					}
					scopeCTEs[strings.ToLower(cteName)] = true
					return nil
				}
			}
		}
	}

	// Otherwise, ClickHouse expression WITH item: WITH <expr> AS <alias>
	return rw.scanExprRange(lo, hi, scopeCTEs)
}

func (rw *sqlASTRewriter) rewriteSelectBlock(selectIdx, hi int, scopeCTEs map[string]bool) error {
	cur := selectIdx + 1

	// Locate top-level FROM inside [cur, hi), if any.
	fromIdx := -1
	for i := cur; i < hi; {
		tok := rw.tokens[i]
		if tok.kind == tokLParen {
			i = rw.matchParen[i] + 1
			continue
		}
		if tok.isKeyword("FROM") {
			fromIdx = i
			break
		}
		i++
	}

	if fromIdx == -1 {
		// Scalar SELECT without outer FROM: still scan projection list for nested scalar subqueries!
		return rw.scanExprRange(cur, hi, scopeCTEs)
	}

	// 1. Scan SELECT projection expressions for scalar/IN/EXISTS subqueries.
	if err := rw.scanExprRange(cur, fromIdx, scopeCTEs); err != nil {
		return err
	}

	// 2. Determine where the FROM/JOIN clause ends at paren-depth 0.
	fromEnd := hi
	for i := fromIdx + 1; i < hi; {
		tok := rw.tokens[i]
		if tok.kind == tokLParen {
			i = rw.matchParen[i] + 1
			continue
		}
		if isPostFromClauseToken(tok) {
			fromEnd = i
			break
		}
		i++
	}

	// 3. Parse and rewrite all physical table targets in FROM and JOIN chains.
	if err := rw.rewriteFromClause(fromIdx+1, fromEnd, scopeCTEs); err != nil {
		return err
	}

	// 4. Scan remaining clauses (PREWHERE, WHERE, GROUP BY, HAVING, ORDER BY, LIMIT, etc.) for nested subqueries.
	return rw.scanExprRange(fromEnd, hi, scopeCTEs)
}

func (rw *sqlASTRewriter) rewriteFromClause(lo, hi int, scopeCTEs map[string]bool) error {
	if lo >= hi {
		return fmt.Errorf("rbac sql syntax error: empty FROM clause")
	}

	pos, err := rw.parseAndRewriteTableFactor(lo, hi, scopeCTEs)
	if err != nil {
		return err
	}

	for pos < hi {
		tok := rw.tokens[pos]

		// Implicit cross join: FROM t1, t2
		if tok.kind == tokComma {
			pos++
			pos, err = rw.parseAndRewriteTableFactor(pos, hi, scopeCTEs)
			if err != nil {
				return err
			}
			continue
		}

		// ClickHouse SAMPLE clause: SAMPLE 0.1 [OFFSET 0.5]
		if tok.isKeyword("SAMPLE") {
			pos++
			sampleStart := pos
			for pos < hi && rw.tokens[pos].kind != tokComma && !isJoinStartToken(rw.tokens[pos]) {
				if rw.tokens[pos].kind == tokLParen {
					pos = rw.matchParen[pos] + 1
				} else {
					pos++
				}
			}
			if err := rw.scanExprRange(sampleStart, pos, scopeCTEs); err != nil {
				return err
			}
			continue
		}

		// ClickHouse [LEFT|INNER] ARRAY JOIN <expr_list> (joins array column, not a physical table)
		if isArrayJoinAt(rw.tokens, pos, hi) {
			for pos < hi && !rw.tokens[pos].isKeyword("JOIN") {
				pos++
			}
			pos++ // consume JOIN
			arrStart := pos
			for pos < hi && rw.tokens[pos].kind != tokComma && !isJoinStartToken(rw.tokens[pos]) {
				if rw.tokens[pos].kind == tokLParen {
					pos = rw.matchParen[pos] + 1
				} else {
					pos++
				}
			}
			if err := rw.scanExprRange(arrStart, pos, scopeCTEs); err != nil {
				return err
			}
			continue
		}

		// Standard / ClickHouse JOIN: [GLOBAL|LOCAL] [ANY|ALL|ASOF|...] [INNER|LEFT|RIGHT|FULL|CROSS] [OUTER] JOIN <table_factor> [ON <expr> | USING (...)]
		if isJoinStartToken(tok) {
			for pos < hi && rw.tokens[pos].kind == tokIdent && joinModifierKeywords[strings.ToUpper(rw.tokens[pos].val)] {
				pos++
			}
			if pos >= hi || !rw.tokens[pos].isKeyword("JOIN") {
				got := "EOF"
				if pos < hi {
					got = rw.tokens[pos].val
				}
				return fmt.Errorf("rbac sql syntax error: expected JOIN keyword, found %q", got)
			}
			pos++ // consume JOIN

			pos, err = rw.parseAndRewriteTableFactor(pos, hi, scopeCTEs)
			if err != nil {
				return err
			}

			// Optional ON <expr> or USING (...)
			if pos < hi && rw.tokens[pos].isKeyword("ON") {
				pos++
				onStart := pos
				for pos < hi && rw.tokens[pos].kind != tokComma && !isJoinStartToken(rw.tokens[pos]) {
					if rw.tokens[pos].kind == tokLParen {
						pos = rw.matchParen[pos] + 1
					} else {
						pos++
					}
				}
				if err := rw.scanExprRange(onStart, pos, scopeCTEs); err != nil {
					return err
				}
			} else if pos < hi && rw.tokens[pos].isKeyword("USING") {
				pos++
				if pos < hi && rw.tokens[pos].kind == tokLParen {
					pos = rw.matchParen[pos] + 1
				} else if pos < hi && rw.tokens[pos].isIdentLike() {
					pos++
				}
			}
			continue
		}

		// Any residual expression/modifier tokens inside FROM: scan and advance safely
		if tok.kind == tokLParen {
			closeIdx := rw.matchParen[pos]
			if rw.looksLikeSubquery(pos+1, closeIdx) {
				if err := rw.rewriteQueryExpr(pos+1, closeIdx, cloneCTEs(scopeCTEs)); err != nil {
					return err
				}
			} else if err := rw.scanExprRange(pos+1, closeIdx, scopeCTEs); err != nil {
				return err
			}
			pos = closeIdx + 1
		} else {
			pos++
		}
	}

	return nil
}

func isArrayJoinAt(tokens []sqlToken, pos, hi int) bool {
	if pos < hi && tokens[pos].isKeyword("ARRAY") && pos+1 < hi && tokens[pos+1].isKeyword("JOIN") {
		return true
	}
	if pos+2 < hi && (tokens[pos].isKeyword("LEFT") || tokens[pos].isKeyword("INNER")) &&
		tokens[pos+1].isKeyword("ARRAY") && tokens[pos+2].isKeyword("JOIN") {
		return true
	}
	return false
}

func (rw *sqlASTRewriter) consumeOptionalAlias(pos, hi int) int {
	if pos < hi && rw.tokens[pos].isKeyword("AS") {
		if pos+1 < hi && rw.tokens[pos+1].isIdentLike() {
			return pos + 2
		}
		return pos
	}
	if pos < hi && (rw.tokens[pos].kind == tokQuotedIdent || (rw.tokens[pos].kind == tokIdent && !isReservedAfterTable(rw.tokens[pos].val))) {
		return pos + 1
	}
	return pos
}

func (rw *sqlASTRewriter) parseAndRewriteTableFactor(pos, hi int, scopeCTEs map[string]bool) (int, error) {
	if pos >= hi {
		return 0, fmt.Errorf("rbac sql syntax error: expected table or subquery in FROM/JOIN")
	}

	// 1. Derived subquery `(SELECT ...)` or parenthesized join `(t1 JOIN t2 ON ...)`
	if rw.tokens[pos].kind == tokLParen {
		closeIdx := rw.matchParen[pos]
		if rw.looksLikeTableShorthand(pos+1, closeIdx) {
			return 0, fmt.Errorf("rbac policy denied: TABLE shorthand syntax is prohibited; use SELECT ... FROM")
		}
		if rw.looksLikeSubquery(pos+1, closeIdx) {
			if err := rw.rewriteQueryExpr(pos+1, closeIdx, cloneCTEs(scopeCTEs)); err != nil {
				return 0, err
			}
		} else {
			if err := rw.rewriteFromClause(pos+1, closeIdx, scopeCTEs); err != nil {
				return 0, err
			}
		}
		next := rw.consumeOptionalAlias(closeIdx+1, hi)
		return next, nil
	}

	if !rw.tokens[pos].isIdentLike() {
		return 0, fmt.Errorf("rbac sql syntax error: unexpected token %q in FROM/JOIN target", rw.tokens[pos].raw)
	}

	spanStartIdx := pos
	var dbName, tblName string
	if pos+2 < hi && rw.tokens[pos+1].kind == tokDot && rw.tokens[pos+2].isIdentLike() {
		dbName = rw.tokens[pos].val
		tblName = rw.tokens[pos+2].val
		pos += 3
	} else {
		tblName = rw.tokens[pos].val
		pos += 1
	}

	// 2. Table function call: func(...)
	if pos < hi && rw.tokens[pos].kind == tokLParen {
		if isBlockedClickHouseFunction(tblName) || dbName != "" {
			return 0, fmt.Errorf("rbac policy denied: table function %q is prohibited", tblName)
		}
		closeIdx := rw.matchParen[pos]
		if err := rw.scanExprRange(pos+1, closeIdx, scopeCTEs); err != nil {
			return 0, err
		}
		next := rw.consumeOptionalAlias(closeIdx+1, hi)
		return next, nil
	}

	// 3. Physical table or CTE reference: [db.]table [FINAL] [[AS] alias] [FINAL]
	hasFinal := false
	if pos < hi && rw.tokens[pos].isKeyword("FINAL") {
		hasFinal = true
		pos++
	}

	effectiveAlias := tblName
	if pos < hi && rw.tokens[pos].isKeyword("AS") {
		if pos+1 >= hi || !rw.tokens[pos+1].isIdentLike() {
			return 0, fmt.Errorf("rbac sql syntax error: expected alias identifier after AS")
		}
		effectiveAlias = rw.tokens[pos+1].val
		pos += 2
	} else if pos < hi && (rw.tokens[pos].kind == tokQuotedIdent || (rw.tokens[pos].kind == tokIdent && !isReservedAfterTable(rw.tokens[pos].val))) {
		effectiveAlias = rw.tokens[pos].val
		pos += 1
	}

	if pos < hi && rw.tokens[pos].isKeyword("FINAL") {
		hasFinal = true
		pos++
	}

	spanEndIdx := pos - 1

	// Active CTE check: an unqualified identifier matching an in-scope CTE reads the already-governed CTE.
	if dbName == "" && scopeCTEs[strings.ToLower(tblName)] {
		return pos, nil
	}

	effectiveDB := dbName
	if effectiveDB == "" {
		effectiveDB = rw.defaultDB
	}

	if isScopedTenant(rw.principal) && isSystemCatalogDB(effectiveDB) {
		return 0, fmt.Errorf(
			"rbac policy denied: tenant %q is prohibited from querying %s.%s",
			rw.principal.TenantID, effectiveDB, tblName,
		)
	}

	var schema *plugin.TableSchemaView
	if rw.resolveSchema != nil {
		schema = rw.resolveSchema(effectiveDB, tblName)
		if schema == nil && effectiveDB == "" {
			schema = rw.resolveSchema("default", tblName)
		}
	}
	if schema == nil {
		schema = builtinFallbackSchema(effectiveDB, tblName)
		if effectiveDB == "" && schema != nil && schema.Database != "" {
			effectiveDB = schema.Database
		}
	}

	mut, err := rw.mutator.evaluateForSchema(rw.principal, effectiveDB, tblName, schema)
	if err != nil {
		return 0, err
	}
	for _, r := range mut.AppliedRules {
		rw.recordRule(r)
	}

	if len(mut.MandatoryPredicates) == 0 && len(mut.RedactedColumns) == 0 {
		return pos, nil
	}

	inlineView, err := buildGovernedInlineView(effectiveDB, tblName, effectiveAlias, hasFinal, schema, mut, rw.usesNumericAgg)
	if err != nil {
		return 0, err
	}

	startByte := rw.tokens[spanStartIdx].start
	endByte := rw.tokens[spanEndIdx].end
	rw.patches = append(rw.patches, bytePatch{
		start:       startByte,
		end:         endByte,
		replacement: padReplacementIfNeeded(rw.rawSQL, startByte, endByte, inlineView),
	})

	return pos, nil
}

func (rw *sqlASTRewriter) looksLikeSubquery(lo, hi int) bool {
	p := lo
	for p < hi && rw.tokens[p].kind == tokLParen {
		p++
	}
	return p < hi && (rw.tokens[p].isKeyword("SELECT") || rw.tokens[p].isKeyword("WITH"))
}

func (rw *sqlASTRewriter) looksLikeTableShorthand(lo, hi int) bool {
	p := lo
	for p < hi && rw.tokens[p].kind == tokLParen {
		p++
	}
	return p < hi && rw.tokens[p].isKeyword("TABLE")
}

// scanExprRange walks arbitrary SQL expression ranges (SELECT projections, WHERE, PREWHERE,
// JOIN ON, HAVING, ORDER BY, function args) and recursively rewrites any nested (SELECT ...) subqueries.
func (rw *sqlASTRewriter) scanExprRange(lo, hi int, scopeCTEs map[string]bool) error {
	for i := lo; i < hi; {
		if rw.tokens[i].kind == tokLParen {
			closeIdx := rw.matchParen[i]
			if rw.looksLikeTableShorthand(i+1, closeIdx) {
				return fmt.Errorf("rbac policy denied: TABLE shorthand syntax is prohibited; use SELECT ... FROM")
			}
			if rw.looksLikeSubquery(i+1, closeIdx) {
				if err := rw.rewriteQueryExpr(i+1, closeIdx, cloneCTEs(scopeCTEs)); err != nil {
					return err
				}
			} else {
				if err := rw.scanExprRange(i+1, closeIdx, scopeCTEs); err != nil {
					return err
				}
			}
			i = closeIdx + 1
			continue
		}
		i++
	}
	return nil
}

func buildGovernedInlineView(
	dbName, tblName, effectiveAlias string,
	hasFinal bool,
	schema *plugin.TableSchemaView,
	mut plugin.PolicyMutation,
	usesNumericAgg bool,
) (string, error) {
	redacted := make(map[string]bool, len(mut.RedactedColumns))
	for _, rc := range mut.RedactedColumns {
		redacted[strings.ToLower(rc)] = true
	}

	var projCols string
	if schema != nil && len(schema.Columns) > 0 {
		cols := make([]string, 0, len(schema.Columns))
		for _, c := range schema.Columns {
			lowerCol := strings.ToLower(c.Name)
			if redacted[lowerCol] {
				if lowerCol == "customer_email" || strings.Contains(lowerCol, "email") {
					cols = append(cols, fmt.Sprintf("'[REDACTED_EMAIL]' AS %s", quoteIdentCH(c.Name)))
				} else if c.IsNumeric && usesNumericAgg {
					cols = append(cols, fmt.Sprintf("0.0 AS %s", quoteIdentCH(c.Name)))
				} else {
					cols = append(cols, fmt.Sprintf("'[REDACTED]' AS %s", quoteIdentCH(c.Name)))
				}
			} else {
				cols = append(cols, quoteIdentCH(c.Name))
			}
		}
		projCols = strings.Join(cols, ", ")
	} else {
		if len(redacted) > 0 {
			return "", fmt.Errorf("rbac policy error: cannot resolve physical columns to redact %v on %s.%s", mut.RedactedColumns, dbName, tblName)
		}
		projCols = "*"
	}

	sourceTable := quoteIdentCH(tblName)
	if dbName != "" {
		sourceTable = fmt.Sprintf("%s.%s", quoteIdentCH(dbName), quoteIdentCH(tblName))
	}
	if hasFinal {
		sourceTable += " FINAL"
	}

	filterClause := ""
	if len(mut.MandatoryPredicates) > 0 {
		preds := make([]string, 0, len(mut.MandatoryPredicates))
		for _, mp := range mut.MandatoryPredicates {
			preds = append(preds, compileRowPredicateCH(mp))
		}
		filterKW := "PREWHERE"
		if schema != nil && schema.Engine != "" && !strings.Contains(schema.Engine, "MergeTree") {
			filterKW = "WHERE"
		}
		filterClause = fmt.Sprintf(" %s %s", filterKW, strings.Join(preds, " AND "))
	}

	return fmt.Sprintf("(SELECT %s FROM %s%s) AS %s", projCols, sourceTable, filterClause, quoteIdentCH(effectiveAlias)), nil
}

func compileRowPredicateCH(p plugin.RowPredicate) string {
	col := quoteIdentCH(p.Field)
	switch strings.ToLower(p.Operator) {
	case "in":
		vals := make([]string, 0, len(p.Values))
		for _, v := range p.Values {
			vals = append(vals, quoteStringCH(v))
		}
		return fmt.Sprintf("%s IN (%s)", col, strings.Join(vals, ", "))
	default:
		return fmt.Sprintf("%s = %s", col, quoteStringCH(p.Value))
	}
}

func quoteIdentCH(ident string) string {
	escaped := strings.ReplaceAll(ident, "\\", "\\\\")
	escaped = strings.ReplaceAll(escaped, "`", "\\`")
	return "`" + escaped + "`"
}

func quoteStringCH(s string) string {
	escaped := strings.ReplaceAll(s, "\\", "\\\\")
	escaped = strings.ReplaceAll(escaped, "'", "\\'")
	return "'" + escaped + "'"
}

func padReplacementIfNeeded(raw string, start, end int, rep string) string {
	needLead := start > 0 && !isSQLDelimiter(raw[start-1])
	needTrail := end < len(raw) && !isSQLDelimiter(raw[end])
	if needLead {
		rep = " " + rep
	}
	if needTrail {
		rep = rep + " "
	}
	return rep
}

func isSQLDelimiter(b byte) bool {
	switch b {
	case ' ', '\t', '\n', '\r', '(', ')', ',', ';':
		return true
	}
	return false
}

func applyDisjointPatches(raw string, patches []bytePatch) (string, error) {
	if len(patches) == 0 {
		return raw, nil
	}
	sorted := make([]bytePatch, len(patches))
	copy(sorted, patches)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].start != sorted[j].start {
			return sorted[i].start < sorted[j].start
		}
		return sorted[i].end < sorted[j].end
	})

	var sb strings.Builder
	sb.Grow(len(raw) + len(sorted)*192)
	cursor := 0
	for _, p := range sorted {
		if p.start < cursor || p.end < p.start || p.end > len(raw) {
			return "", fmt.Errorf("internal rbac ast rewrite error: overlapping patch [%d:%d] at cursor %d", p.start, p.end, cursor)
		}
		sb.WriteString(raw[cursor:p.start])
		sb.WriteString(p.replacement)
		cursor = p.end
	}
	sb.WriteString(raw[cursor:])
	return sb.String(), nil
}

// tokenizeSQL performs lexical analysis of ClickHouse SQL, handling single-quoted strings,
// double-quoted and backticked identifiers, nested /* ... */ block comments, -- line comments,
// numbers, identifiers, and punctuation while preserving exact byte offsets.
func tokenizeSQL(sql string) ([]sqlToken, error) {
	var tokens []sqlToken
	n := len(sql)
	i := 0

	for i < n {
		c := sql[i]

		// Whitespace
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f' {
			i++
			continue
		}

		// Line comment: -- ... \n
		if c == '-' && i+1 < n && sql[i+1] == '-' {
			i += 2
			for i < n && sql[i] != '\n' {
				i++
			}
			continue
		}

		// Block comment (ClickHouse supports nested /* /* ... */ */ comments)
		if c == '/' && i+1 < n && sql[i+1] == '*' {
			depth := 1
			i += 2
			for i < n && depth > 0 {
				if i+1 < n && sql[i] == '/' && sql[i+1] == '*' {
					depth++
					i += 2
				} else if i+1 < n && sql[i] == '*' && sql[i+1] == '/' {
					depth--
					i += 2
				} else {
					i++
				}
			}
			if depth > 0 {
				return nil, fmt.Errorf("rbac sql syntax error: unterminated block comment")
			}
			continue
		}

		// Single-quoted string literal: '...' (handles \' \\ and '')
		if c == '\'' {
			start := i
			i++
			closed := false
			for i < n {
				if sql[i] == '\\' {
					if i+1 >= n {
						return nil, fmt.Errorf("rbac sql syntax error: unterminated escape in string literal")
					}
					i += 2
					continue
				}
				if sql[i] == '\'' {
					if i+1 < n && sql[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				return nil, fmt.Errorf("rbac sql syntax error: unterminated string literal")
			}
			tokens = append(tokens, sqlToken{
				kind:  tokString,
				raw:   sql[start:i],
				val:   sql[start:i],
				start: start,
				end:   i,
			})
			continue
		}

		// Backticked (`...`) or double-quoted ("...") identifier
		if c == '`' || c == '"' {
			quote := c
			start := i
			i++
			closed := false
			var unescaped strings.Builder
			for i < n {
				if sql[i] == '\\' {
					if i+1 >= n {
						return nil, fmt.Errorf("rbac sql syntax error: unterminated escape in quoted identifier")
					}
					unescaped.WriteByte(sql[i+1])
					i += 2
					continue
				}
				if sql[i] == quote {
					if i+1 < n && sql[i+1] == quote {
						unescaped.WriteByte(quote)
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				unescaped.WriteByte(sql[i])
				i++
			}
			if !closed {
				return nil, fmt.Errorf("rbac sql syntax error: unterminated quoted identifier")
			}
			tokens = append(tokens, sqlToken{
				kind:  tokQuotedIdent,
				raw:   sql[start:i],
				val:   unescaped.String(),
				start: start,
				end:   i,
			})
			continue
		}

		// Numeric literal
		if c >= '0' && c <= '9' {
			start := i
			if c == '0' && i+1 < n && (sql[i+1] == 'x' || sql[i+1] == 'X') {
				i += 2
				for i < n && isHexDigit(sql[i]) {
					i++
				}
			} else {
				for i < n && sql[i] >= '0' && sql[i] <= '9' {
					i++
				}
				if i < n && sql[i] == '.' && i+1 < n && sql[i+1] >= '0' && sql[i+1] <= '9' {
					i++
					for i < n && sql[i] >= '0' && sql[i] <= '9' {
						i++
					}
				}
				if i < n && (sql[i] == 'e' || sql[i] == 'E') {
					next := i + 1
					if next < n && (sql[next] == '+' || sql[next] == '-') {
						next++
					}
					if next < n && sql[next] >= '0' && sql[next] <= '9' {
						i = next + 1
						for i < n && sql[i] >= '0' && sql[i] <= '9' {
							i++
						}
					}
				}
			}
			tokens = append(tokens, sqlToken{
				kind:  tokNumber,
				raw:   sql[start:i],
				val:   sql[start:i],
				start: start,
				end:   i,
			})
			continue
		}

		// Unquoted identifier or keyword
		if isIdentStart(c) {
			start := i
			i++
			for i < n && isIdentPart(sql[i]) {
				i++
			}
			word := sql[start:i]
			tokens = append(tokens, sqlToken{
				kind:  tokIdent,
				raw:   word,
				val:   word,
				start: start,
				end:   i,
			})
			continue
		}

		// Punctuation & symbols
		start := i
		i++
		kind := tokSymbol
		switch c {
		case '(':
			kind = tokLParen
		case ')':
			kind = tokRParen
		case ',':
			kind = tokComma
		case '.':
			kind = tokDot
		case ';':
			kind = tokSemicolon
		}
		tokens = append(tokens, sqlToken{
			kind:  kind,
			raw:   sql[start:i],
			val:   sql[start:i],
			start: start,
			end:   i,
		})
	}

	return tokens, nil
}

func isIdentStart(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b == '_' || b == '$' || b >= 0x80
}

func isIdentPart(b byte) bool {
	return isIdentStart(b) || (b >= '0' && b <= '9')
}

func isHexDigit(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}

// Built-in fallback table schemas for unit testing when resolveSchema returns nil.
func builtinFallbackSchema(database, table string) *plugin.TableSchemaView {
	lowerDB := strings.ToLower(strings.TrimSpace(database))
	lowerTbl := strings.ToLower(strings.TrimSpace(table))

	col := func(name, typ string, isNum bool) plugin.ColumnView {
		return plugin.ColumnView{Name: name, Type: typ, IsNumeric: isNum}
	}

	switch {
	case (lowerDB == "" || lowerDB == "commerce") && lowerTbl == "orders_wide":
		return &plugin.TableSchemaView{
			Database: "commerce",
			Table:    "orders_wide",
			Engine:   "MergeTree",
			Columns: []plugin.ColumnView{
				col("order_ts", "DateTime64(3)", false),
				col("order_id", "String", false),
				col("tenant_id", "LowCardinality(String)", false),
				col("customer_email", "String", false),
				col("customer_tier", "LowCardinality(String)", false),
				col("region", "LowCardinality(String)", false),
				col("payment_gateway", "LowCardinality(String)", false),
				col("order_total_cents", "Int64", true),
				col("order_total_usd", "Float64", true),
				col("checkout_status", "LowCardinality(String)", false),
				col("items_count", "UInt16", true),
				col("cart_trace_id", "String", false),
				col("metadata", "JSON", false),
			},
		}

	case (lowerDB == "" || lowerDB == "otel") && lowerTbl == "traces":
		return &plugin.TableSchemaView{
			Database: "otel",
			Table:    "traces",
			Engine:   "MergeTree",
			Columns: []plugin.ColumnView{
				col("timestamp", "DateTime64(3)", false),
				col("tenant_id", "LowCardinality(String)", false),
				col("service_name", "LowCardinality(String)", false),
				col("span_name", "LowCardinality(String)", false),
				col("trace_id", "String", false),
				col("span_id", "String", false),
				col("parent_span_id", "String", false),
				col("duration_ns", "UInt64", true),
				col("duration_ms", "Float64", true),
				col("status_code", "LowCardinality(String)", false),
				col("http_status", "UInt16", true),
				col("region", "LowCardinality(String)", false),
				col("payment_gateway", "LowCardinality(String)", false),
				col("resource_attributes", "Map(LowCardinality(String), String)", false),
				col("span_attributes", "JSON", false),
			},
		}

	case (lowerDB == "" || lowerDB == "otel") && lowerTbl == "logs":
		return &plugin.TableSchemaView{
			Database: "otel",
			Table:    "logs",
			Engine:   "MergeTree",
			Columns: []plugin.ColumnView{
				col("timestamp", "DateTime64(3)", false),
				col("tenant_id", "LowCardinality(String)", false),
				col("service_name", "LowCardinality(String)", false),
				col("severity_text", "LowCardinality(String)", false),
				col("body", "String", false),
				col("trace_id", "String", false),
				col("span_id", "String", false),
				col("region", "LowCardinality(String)", false),
				col("payment_gateway", "LowCardinality(String)", false),
				col("resource_attributes", "Map(LowCardinality(String), String)", false),
				col("log_attributes", "JSON", false),
			},
		}

	case (lowerDB == "" || lowerDB == "otel") && lowerTbl == "metrics":
		return &plugin.TableSchemaView{
			Database: "otel",
			Table:    "metrics",
			Engine:   "MergeTree",
			Columns: []plugin.ColumnView{
				col("timestamp", "DateTime64(3)", false),
				col("service_name", "LowCardinality(String)", false),
				col("metric_name", "LowCardinality(String)", false),
				col("metric_unit", "LowCardinality(String)", false),
				col("value", "Float64", true),
				col("attributes", "Map(LowCardinality(String), String)", false),
			},
		}

	case (lowerDB == "" || lowerDB == "genai") && lowerTbl == "agent_runs":
		return &plugin.TableSchemaView{
			Database: "genai",
			Table:    "agent_runs",
			Engine:   "MergeTree",
			Columns: []plugin.ColumnView{
				col("run_ts", "DateTime64(3)", false),
				col("run_id", "String", false),
				col("trace_id", "String", false),
				col("span_id", "String", false),
				col("tenant_id", "LowCardinality(String)", false),
				col("agent_name", "LowCardinality(String)", false),
				col("model", "LowCardinality(String)", false),
				col("prompt_tokens", "UInt32", true),
				col("reasoning_tokens", "UInt32", true),
				col("completion_tokens", "UInt32", true),
				col("latency_ms", "Float64", true),
				col("cost_usd", "Float64", true),
				col("status", "LowCardinality(String)", false),
				col("tool_error", "LowCardinality(String)", false),
				col("payment_gateway", "LowCardinality(String)", false),
				col("attributes", "JSON", false),
			},
		}

	case (lowerDB == "" || lowerDB == "meridian") && lowerTbl == "settlement_ledger":
		return &plugin.TableSchemaView{
			Database: "meridian",
			Table:    "settlement_ledger",
			Engine:   "MergeTree",
			Columns: []plugin.ColumnView{
				col("settled_at", "DateTime64(3)", false),
				col("account_tier", "LowCardinality(String)", false),
				col("clearing_rail", "LowCardinality(String)", false),
				col("settlement_status", "LowCardinality(String)", false),
				col("workload_account", "LowCardinality(String)", false),
				col("tx_id", "String", false),
				col("trace_id", "String", false),
				col("operator_handle", "String", false),
				col("amount_usd", "Float64", true),
				col("latency_ms", "Float64", true),
				col("attempt", "UInt8", true),
				col("context", "JSON", false),
				col("labels", "Map(LowCardinality(String), String)", false),
			},
		}

	case (lowerDB == "" || lowerDB == "meridian") && lowerTbl == "runtime_logs":
		return &plugin.TableSchemaView{
			Database: "meridian",
			Table:    "runtime_logs",
			Engine:   "MergeTree",
			Columns: []plugin.ColumnView{
				col("ts", "DateTime64(3)", false),
				col("service", "LowCardinality(String)", false),
				col("level", "LowCardinality(String)", false),
				col("message", "String", false),
				col("trace_id", "String", false),
				col("span_id", "String", false),
				col("resource", "Map(LowCardinality(String), String)", false),
				col("attrs", "JSON", false),
			},
		}

	case (lowerDB == "" || lowerDB == "meridian") && lowerTbl == "distributed_spans":
		return &plugin.TableSchemaView{
			Database: "meridian",
			Table:    "distributed_spans",
			Engine:   "MergeTree",
			Columns: []plugin.ColumnView{
				col("start_time", "DateTime64(3)", false),
				col("trace_id", "String", false),
				col("span_id", "String", false),
				col("parent_span_id", "String", false),
				col("service", "LowCardinality(String)", false),
				col("operation", "LowCardinality(String)", false),
				col("duration_ns", "UInt64", true),
				col("duration_ms", "Float64", true),
				col("status", "LowCardinality(String)", false),
				col("resource", "Map(LowCardinality(String), String)", false),
				col("span_attrs", "Map(LowCardinality(String), String)", false),
			},
		}

	case (lowerDB == "" || lowerDB == "meridian" || lowerDB == "commerce") && lowerTbl == "commerce_checkout_events":
		return &plugin.TableSchemaView{
			Database: "meridian",
			Table:    "commerce_checkout_events",
			Engine:   "MergeTree",
			Columns: []plugin.ColumnView{
				col("event_time", "DateTime64(3)", false),
				col("merchant_tier", "LowCardinality(String)", false),
				col("payment_provider", "LowCardinality(String)", false),
				col("outcome", "LowCardinality(String)", false),
				col("customer_email", "String", false),
				col("cart_usd", "Float64", true),
				col("trace_id", "String", false),
			},
		}
	}

	return nil
}
