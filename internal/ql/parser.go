package ql

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
)

type tokenType int

const (
	tokEOF tokenType = iota
	tokPipe
	tokIdent
	tokString
	tokNumber
	tokDuration
	tokComma
	tokLParen
	tokRParen
	tokOp
)

type token struct {
	typ tokenType
	val string
	pos int
}

func tokenize(src string) ([]token, error) {
	var toks []token
	i := 0
	n := len(src)

	for i < n {
		if unicode.IsSpace(rune(src[i])) {
			i++
			continue
		}
		if i+1 < n && ((src[i] == '/' && src[i+1] == '/') || (src[i] == '-' && src[i+1] == '-')) {
			for i < n && src[i] != '\n' {
				i++
			}
			continue
		}

		ch := src[i]
		switch ch {
		case '|':
			toks = append(toks, token{typ: tokPipe, val: "|", pos: i})
			i++
		case ',':
			toks = append(toks, token{typ: tokComma, val: ",", pos: i})
			i++
		case '(':
			toks = append(toks, token{typ: tokLParen, val: "(", pos: i})
			i++
		case ')':
			toks = append(toks, token{typ: tokRParen, val: ")", pos: i})
			i++
		case '"', '\'':
			quote := ch
			start := i
			i++
			var sb strings.Builder
			for i < n && src[i] != quote {
				if src[i] == '\\' && i+1 < n {
					i++
					switch src[i] {
					case 'n':
						sb.WriteByte('\n')
					case 't':
						sb.WriteByte('\t')
					default:
						sb.WriteByte(src[i])
					}
					i++
					continue
				}
				sb.WriteByte(src[i])
				i++
			}
			if i >= n {
				return nil, fmt.Errorf("unterminated string literal at pos %d", start)
			}
			i++
			toks = append(toks, token{typ: tokString, val: sb.String(), pos: start})

		case '=', '!', '>', '<', '+', '-', '*', '/':
			start := i
			if i+1 < n {
				two := src[i : i+2]
				if two == "==" || two == "!=" || two == ">=" || two == "<=" || two == "=~" || two == "!~" {
					toks = append(toks, token{typ: tokOp, val: two, pos: start})
					i += 2
					continue
				}
			}
			if ch == '!' && i+1 < n && unicode.IsLetter(rune(src[i+1])) {
				i++
				idStart := i
				for i < n && (unicode.IsLetter(rune(src[i])) || unicode.IsDigit(rune(src[i])) || src[i] == '_') {
					i++
				}
				word := "!" + src[idStart:i]
				toks = append(toks, token{typ: tokIdent, val: word, pos: start})
				continue
			}
			toks = append(toks, token{typ: tokOp, val: string(ch), pos: start})
			i++

		default:
			if unicode.IsDigit(rune(ch)) {
				start := i
				for i < n && (unicode.IsDigit(rune(src[i])) || src[i] == '.') {
					i++
				}
				numPart := src[start:i]
				unitStart := i
				for i < n && unicode.IsLetter(rune(src[i])) {
					i++
				}
				unit := src[unitStart:i]
				if unit != "" {
					switch unit {
					case "ms", "s", "m", "h", "d", "w":
						toks = append(toks, token{typ: tokDuration, val: numPart + unit, pos: start})
						continue
					default:
						return nil, fmt.Errorf("invalid numeric or duration literal %q at pos %d", src[start:i], start)
					}
				}
				toks = append(toks, token{typ: tokNumber, val: numPart, pos: start})
				continue
			}

			if unicode.IsLetter(rune(ch)) || ch == '_' || ch == '`' {
				start := i
				if ch == '`' {
					i++
					for i < n && src[i] != '`' {
						i++
					}
					if i >= n {
						return nil, fmt.Errorf("unterminated backtick identifier at pos %d", start)
					}
					val := src[start+1 : i]
					i++
					toks = append(toks, token{typ: tokIdent, val: val, pos: start})
					continue
				}
				for i < n && (unicode.IsLetter(rune(src[i])) || unicode.IsDigit(rune(src[i])) || src[i] == '_' || src[i] == '.') {
					i++
				}
				toks = append(toks, token{typ: tokIdent, val: src[start:i], pos: start})
				continue
			}

			return nil, fmt.Errorf("unexpected character %q at pos %d", ch, i)
		}
	}

	toks = append(toks, token{typ: tokEOF, pos: n})
	return toks, nil
}

type parser struct {
	toks []token
	pos  int
}

func (p *parser) cur() token {
	if p.pos >= len(p.toks) {
		return token{typ: tokEOF}
	}
	return p.toks[p.pos]
}

func (p *parser) next() token {
	t := p.cur()
	if p.pos < len(p.toks) {
		p.pos++
	}
	return t
}

func (p *parser) matchIdentCI(word string) bool {
	if p.cur().typ == tokIdent && strings.EqualFold(p.cur().val, word) {
		p.next()
		return true
	}
	return false
}

// ParsePipeline parses a Granule piped query string into a shared PipelineAST.
func ParsePipeline(input string) (*PipelineAST, error) {
	trimmed := strings.TrimSpace(input)
	if trimmed == "" {
		return nil, fmt.Errorf("query is empty")
	}

	toks, err := tokenize(trimmed)
	if err != nil {
		return nil, err
	}

	p := &parser{toks: toks}
	ast := &PipelineAST{}

	if p.cur().typ == tokIdent {
		firstLower := strings.ToLower(p.cur().val)
		switch firstLower {
		case "where", "filter", "search", "join", "extend", "project", "select", "summarize", "stats", "sort", "order", "limit", "take", "head", "top":
		default:
			ast.Source = p.next().val
		}
	}

	for p.cur().typ != tokEOF {
		if p.cur().typ == tokPipe {
			p.next()
		}
		if p.cur().typ == tokEOF {
			break
		}
		if p.cur().typ != tokIdent {
			return nil, fmt.Errorf("expected stage name after '|', got %q at pos %d", p.cur().val, p.cur().pos)
		}

		stageKw := strings.ToLower(p.next().val)
		switch stageKw {
		case "where", "filter":
			expr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			ast.Stages = append(ast.Stages, Stage{
				Kind:  StageWhere,
				Where: &WhereStage{Expr: expr},
			})

		case "search":
			st, err := p.parseSearch()
			if err != nil {
				return nil, err
			}
			ast.Stages = append(ast.Stages, Stage{
				Kind:   StageSearch,
				Search: st,
			})

		case "join":
			st, err := p.parseJoin()
			if err != nil {
				return nil, err
			}
			ast.Stages = append(ast.Stages, Stage{
				Kind: StageJoin,
				Join: st,
			})

		case "extend":
			st, err := p.parseExtend()
			if err != nil {
				return nil, err
			}
			ast.Stages = append(ast.Stages, Stage{
				Kind:   StageExtend,
				Extend: st,
			})

		case "project", "select":
			st, err := p.parseProject()
			if err != nil {
				return nil, err
			}
			ast.Stages = append(ast.Stages, Stage{
				Kind:    StageProject,
				Project: st,
			})

		case "summarize", "stats":
			st, err := p.parseSummarize()
			if err != nil {
				return nil, err
			}
			ast.Stages = append(ast.Stages, Stage{
				Kind:      StageSummarize,
				Summarize: st,
			})

		case "sort", "order":
			_ = p.matchIdentCI("by")
			st, err := p.parseSort()
			if err != nil {
				return nil, err
			}
			ast.Stages = append(ast.Stages, Stage{
				Kind: StageSort,
				Sort: st,
			})

		case "limit", "take", "head":
			if p.cur().typ != tokNumber {
				return nil, fmt.Errorf("expected numeric row count after %s, got %q", stageKw, p.cur().val)
			}
			n, err := strconv.Atoi(p.next().val)
			if err != nil || n < 0 {
				return nil, fmt.Errorf("invalid limit value")
			}
			ast.Stages = append(ast.Stages, Stage{
				Kind:  StageLimit,
				Limit: &LimitStage{Count: n},
			})

		case "top":
			if p.cur().typ != tokNumber {
				return nil, fmt.Errorf("expected count after top")
			}
			n, _ := strconv.Atoi(p.next().val)
			_ = p.matchIdentCI("by")
			st, err := p.parseSort()
			if err != nil {
				return nil, err
			}
			ast.Stages = append(ast.Stages,
				Stage{Kind: StageSort, Sort: st},
				Stage{Kind: StageLimit, Limit: &LimitStage{Count: n}},
			)

		default:
			return nil, fmt.Errorf("unknown pipeline stage %q", stageKw)
		}
	}

	return ast, nil
}

func (p *parser) parseSearch() (*SearchStage, error) {
	t := p.cur()
	switch t.typ {
	case tokString, tokIdent, tokNumber, tokDuration:
		p.next()
		return &SearchStage{Term: t.val}, nil
	default:
		return nil, fmt.Errorf("expected search term after 'search', got %q", t.val)
	}
}

func (p *parser) parseJoin() (*JoinStage, error) {
	st := &JoinStage{Kind: "left_any"}
	if p.cur().typ == tokIdent && strings.EqualFold(p.cur().val, "kind") {
		p.next()
		if p.cur().typ != tokOp || (p.cur().val != "=" && p.cur().val != "==") {
			return nil, fmt.Errorf("expected '=' after 'kind' in join, got %q", p.cur().val)
		}
		p.next()
		if p.cur().typ != tokIdent && p.cur().typ != tokString {
			return nil, fmt.Errorf("expected join kind after 'kind=', got %q", p.cur().val)
		}
		st.Kind = strings.ToLower(p.next().val)
	}

	if p.cur().typ != tokIdent && p.cur().typ != tokString {
		return nil, fmt.Errorf("expected target table in join, got %q", p.cur().val)
	}
	st.TargetTable = p.next().val

	if !p.matchIdentCI("on") {
		return nil, fmt.Errorf("expected 'on' after join table %q, got %q", st.TargetTable, p.cur().val)
	}

	hasParen := false
	if p.cur().typ == tokLParen {
		hasParen = true
		p.next()
	}

	if p.cur().typ != tokIdent {
		return nil, fmt.Errorf("expected left join column after 'on', got %q", p.cur().val)
	}
	st.LeftField = p.next().val

	if p.cur().typ != tokOp || (p.cur().val != "==" && p.cur().val != "=") {
		return nil, fmt.Errorf("expected '==' in join condition, got %q", p.cur().val)
	}
	p.next()

	if p.cur().typ != tokIdent {
		return nil, fmt.Errorf("expected right join column after '==', got %q", p.cur().val)
	}
	st.RightField = p.next().val

	if hasParen {
		if p.cur().typ != tokRParen {
			return nil, fmt.Errorf("expected ')' closing join condition")
		}
		p.next()
	}
	return st, nil
}

func (p *parser) parseExtend() (*ExtendStage, error) {
	st := &ExtendStage{}
	for {
		if p.cur().typ != tokIdent {
			return nil, fmt.Errorf("expected alias in extend, got %q", p.cur().val)
		}
		alias := p.next().val
		if p.cur().typ != tokOp || p.cur().val != "=" {
			return nil, fmt.Errorf("expected '=' after %q in extend", alias)
		}
		p.next()
		expr, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		st.Assignments = append(st.Assignments, Assignment{Alias: alias, Expr: expr})
		if p.cur().typ == tokComma {
			p.next()
			continue
		}
		break
	}
	return st, nil
}

func (p *parser) parseProject() (*ProjectStage, error) {
	st := &ProjectStage{}
	for {
		if p.cur().typ == tokIdent && p.pos+1 < len(p.toks) && p.toks[p.pos+1].typ == tokOp && p.toks[p.pos+1].val == "=" {
			alias := p.next().val
			p.next()
			expr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			st.Fields = append(st.Fields, ProjectionField{Alias: alias, Expr: expr})
		} else {
			expr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			st.Fields = append(st.Fields, ProjectionField{Expr: expr})
		}
		if p.cur().typ == tokComma {
			p.next()
			continue
		}
		break
	}
	return st, nil
}

func (p *parser) parseSummarize() (*SummarizeStage, error) {
	st := &SummarizeStage{}
	for {
		if p.cur().typ == tokIdent && strings.EqualFold(p.cur().val, "by") {
			break
		}
		if p.cur().typ == tokPipe || p.cur().typ == tokEOF {
			break
		}

		alias := ""
		if p.cur().typ == tokIdent && p.pos+1 < len(p.toks) && p.toks[p.pos+1].typ == tokOp && p.toks[p.pos+1].val == "=" {
			alias = p.next().val
			p.next()
		}

		if p.cur().typ != tokIdent {
			return nil, fmt.Errorf("expected aggregation function in summarize, got %q", p.cur().val)
		}
		rawFnName := p.next().val
		if p.cur().typ != tokLParen {
			return nil, fmt.Errorf("expected '(' after aggregation %s", rawFnName)
		}
		p.next()

		spec := AggSpec{Alias: alias, Func: canonicalAggName(rawFnName)}

		if strings.EqualFold(spec.Func, "quantile") || strings.EqualFold(spec.Func, "quantileTDigest") {
			qExpr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			if qExpr.Kind == ExprNumber {
				spec.Quantile = qExpr.Num
			} else {
				spec.Quantile = 0.99
			}
			if p.cur().typ == tokComma {
				p.next()
				argExpr, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				spec.Args = []Expr{argExpr}
				if p.cur().typ != tokRParen {
					return nil, fmt.Errorf("expected ')' after quantile arguments")
				}
				p.next()
			} else {
				if p.cur().typ != tokRParen {
					return nil, fmt.Errorf("expected ')' after quantile level")
				}
				p.next()
				if p.cur().typ != tokLParen {
					return nil, fmt.Errorf("expected '(column)' after quantile(%v)", spec.Quantile)
				}
				p.next()
				argExpr, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				spec.Args = []Expr{argExpr}
				if p.cur().typ != tokRParen {
					return nil, fmt.Errorf("expected ')' after quantile column")
				}
				p.next()
			}
		} else {
			// Support 0, 1, or multi-argument aggregations (e.g. sumIf(amount_usd, status == "rail_timeout"), argMax(rail, ts))
			for p.cur().typ != tokRParen && p.cur().typ != tokEOF {
				argExpr, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				spec.Args = append(spec.Args, argExpr)
				if p.cur().typ == tokComma {
					p.next()
				} else {
					break
				}
			}
			if p.cur().typ != tokRParen {
				return nil, fmt.Errorf("expected ')' after %s", rawFnName)
			}
			p.next()
		}

		switch strings.ToLower(rawFnName) {
		case "p50":
			spec.Func = "quantile"
			spec.Quantile = 0.50
		case "p90":
			spec.Func = "quantile"
			spec.Quantile = 0.90
		case "p95":
			spec.Func = "quantile"
			spec.Quantile = 0.95
		case "p99":
			spec.Func = "quantile"
			spec.Quantile = 0.99
		}

		if spec.Alias == "" {
			if len(spec.Args) > 0 && spec.Args[0].Kind == ExprIdent {
				spec.Alias = fmt.Sprintf("%s_%s", strings.ToLower(rawFnName), strings.ReplaceAll(spec.Args[0].Ident, ".", "_"))
			} else {
				spec.Alias = strings.ToLower(rawFnName)
			}
		}

		st.Aggs = append(st.Aggs, spec)
		if p.cur().typ == tokComma {
			p.next()
			continue
		}
		break
	}

	if len(st.Aggs) == 0 {
		st.Aggs = append(st.Aggs, AggSpec{Alias: "count", Func: "count"})
	}

	if p.matchIdentCI("by") {
		for {
			alias := ""
			if p.cur().typ == tokIdent && p.pos+1 < len(p.toks) && p.toks[p.pos+1].typ == tokOp && p.toks[p.pos+1].val == "=" {
				alias = p.next().val
				p.next()
			}
			expr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			gs := GroupSpec{Alias: alias, Expr: expr}
			if expr.Kind == ExprCall && strings.EqualFold(expr.Func, "bin") && len(expr.Args) == 2 {
				gs.Expr = expr.Args[0]
				if expr.Args[1].Kind == ExprDuration || expr.Args[1].Kind == ExprString {
					gs.BinInterval = expr.Args[1].Str
				}
				if gs.Alias == "" {
					gs.Alias = "time_bucket"
				}
			}
			st.By = append(st.By, gs)
			if p.cur().typ == tokComma {
				p.next()
				continue
			}
			break
		}
	}

	return st, nil
}

// canonicalAggName preserves ClickHouse case-sensitive combinators (like countIf, sumIf, avgIf, argMax)
// while normalizing common lowercase/SQL synonyms.
func canonicalAggName(raw string) string {
	switch strings.ToLower(raw) {
	case "count":
		return "count"
	case "countif":
		return "countIf"
	case "sum":
		return "sum"
	case "sumif":
		return "sumIf"
	case "avg", "mean":
		return "avg"
	case "avgif":
		return "avgIf"
	case "min":
		return "min"
	case "max":
		return "max"
	case "uniq", "count_distinct", "dcount":
		return "uniq"
	case "uniqif":
		return "uniqIf"
	case "stddev":
		return "stddevPop"
	case "argmax":
		return "argMax"
	case "argmin":
		return "argMin"
	case "any":
		return "any"
	case "quantile", "quantiletdigest":
		return "quantile"
	default:
		return raw
	}
}

func (p *parser) parseSort() (*SortStage, error) {
	st := &SortStage{}
	for {
		if p.cur().typ != tokIdent {
			return nil, fmt.Errorf("expected field name in sort, got %q", p.cur().val)
		}
		field := p.next().val
		desc := true
		if p.matchIdentCI("asc") {
			desc = false
		} else if p.matchIdentCI("desc") {
			desc = true
		}
		st.Order = append(st.Order, SortSpec{Field: field, Desc: desc})
		if p.cur().typ == tokComma {
			p.next()
			continue
		}
		break
	}
	return st, nil
}

func (p *parser) parseExpr() (Expr, error) {
	return p.parseOr()
}

func (p *parser) parseOr() (Expr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return Expr{}, err
	}
	for p.matchIdentCI("or") {
		right, err := p.parseAnd()
		if err != nil {
			return Expr{}, err
		}
		l, r := left, right
		left = Expr{Kind: ExprBinary, Op: "or", Left: &l, Right: &r}
	}
	return left, nil
}

func (p *parser) parseAnd() (Expr, error) {
	left, err := p.parseNot()
	if err != nil {
		return Expr{}, err
	}
	for p.matchIdentCI("and") {
		right, err := p.parseNot()
		if err != nil {
			return Expr{}, err
		}
		l, r := left, right
		left = Expr{Kind: ExprBinary, Op: "and", Left: &l, Right: &r}
	}
	return left, nil
}

func (p *parser) parseNot() (Expr, error) {
	if p.matchIdentCI("not") {
		sub, err := p.parseNot()
		if err != nil {
			return Expr{}, err
		}
		return Expr{Kind: ExprUnary, Op: "not", Left: &sub}, nil
	}
	return p.parseComparison()
}

func (p *parser) parseComparison() (Expr, error) {
	left, err := p.parseAdditive()
	if err != nil {
		return Expr{}, err
	}

	if p.cur().typ == tokIdent {
		kw := strings.ToLower(p.cur().val)
		switch kw {
		case "is":
			p.next()
			neg := p.matchIdentCI("not")
			if p.matchIdentCI("null") || p.matchIdentCI("empty") {
				l := left
				op := "is null"
				if neg {
					op = "is not null"
				}
				return Expr{Kind: ExprUnary, Op: op, Left: &l}, nil
			}
			return Expr{}, fmt.Errorf("expected 'null' or 'empty' after 'is'")

		case "in":
			p.next()
			if p.cur().typ != tokLParen {
				return Expr{}, fmt.Errorf("expected '(' after 'in'")
			}
			p.next()
			var list []Expr
			for p.cur().typ != tokRParen && p.cur().typ != tokEOF {
				item, err := p.parseAdditive()
				if err != nil {
					return Expr{}, err
				}
				list = append(list, item)
				if p.cur().typ == tokComma {
					p.next()
				} else {
					break
				}
			}
			if p.cur().typ != tokRParen {
				return Expr{}, fmt.Errorf("expected ')' closing 'in' list")
			}
			p.next()
			l := left
			return Expr{Kind: ExprIn, Op: "in", Left: &l, List: list}, nil

		case "contains", "!contains", "startswith", "endswith":
			op := p.next().val
			right, err := p.parseAdditive()
			if err != nil {
				return Expr{}, err
			}
			l, r := left, right
			return Expr{Kind: ExprBinary, Op: strings.ToLower(op), Left: &l, Right: &r}, nil
		}
	}

	if p.cur().typ == tokOp {
		op := p.cur().val
		switch op {
		case "==", "=", "!=", ">", ">=", "<", "<=", "=~", "!~":
			p.next()
			if op == "=" {
				op = "=="
			}
			right, err := p.parseAdditive()
			if err != nil {
				return Expr{}, err
			}
			l, r := left, right
			return Expr{Kind: ExprBinary, Op: op, Left: &l, Right: &r}, nil
		}
	}

	return left, nil
}

func (p *parser) parseAdditive() (Expr, error) {
	left, err := p.parseMultiplicative()
	if err != nil {
		return Expr{}, err
	}
	for p.cur().typ == tokOp && (p.cur().val == "+" || p.cur().val == "-") {
		op := p.next().val
		right, err := p.parseMultiplicative()
		if err != nil {
			return Expr{}, err
		}
		l, r := left, right
		left = Expr{Kind: ExprBinary, Op: op, Left: &l, Right: &r}
	}
	return left, nil
}

func (p *parser) parseMultiplicative() (Expr, error) {
	left, err := p.parsePrimary()
	if err != nil {
		return Expr{}, err
	}
	for p.cur().typ == tokOp && (p.cur().val == "*" || p.cur().val == "/") {
		op := p.next().val
		right, err := p.parsePrimary()
		if err != nil {
			return Expr{}, err
		}
		l, r := left, right
		left = Expr{Kind: ExprBinary, Op: op, Left: &l, Right: &r}
	}
	return left, nil
}

func (p *parser) parsePrimary() (Expr, error) {
	t := p.cur()
	switch t.typ {
	case tokLParen:
		p.next()
		inner, err := p.parseExpr()
		if err != nil {
			return Expr{}, err
		}
		if p.cur().typ != tokRParen {
			return Expr{}, fmt.Errorf("expected ')'")
		}
		p.next()
		return inner, nil

	case tokString:
		p.next()
		return Expr{Kind: ExprString, Str: t.val}, nil

	case tokDuration:
		p.next()
		return Expr{Kind: ExprDuration, Str: t.val}, nil

	case tokNumber:
		p.next()
		f, err := strconv.ParseFloat(t.val, 64)
		if err != nil {
			return Expr{}, fmt.Errorf("invalid number %q", t.val)
		}
		return Expr{Kind: ExprNumber, Num: f, RawNum: t.val}, nil

	case tokOp:
		if t.val == "-" {
			p.next()
			sub, err := p.parsePrimary()
			if err != nil {
				return Expr{}, err
			}
			if sub.Kind == ExprNumber {
				sub.Num = -sub.Num
				sub.RawNum = "-" + sub.RawNum
				return sub, nil
			}
			return Expr{Kind: ExprUnary, Op: "-", Left: &sub}, nil
		}

	case tokIdent:
		p.next()
		if strings.EqualFold(t.val, "true") {
			return Expr{Kind: ExprBool, Bool: true}, nil
		}
		if strings.EqualFold(t.val, "false") {
			return Expr{Kind: ExprBool, Bool: false}, nil
		}
		if p.cur().typ == tokLParen {
			p.next()
			var args []Expr
			for p.cur().typ != tokRParen && p.cur().typ != tokEOF {
				arg, err := p.parseExpr()
				if err != nil {
					return Expr{}, err
				}
				args = append(args, arg)
				if p.cur().typ == tokComma {
					p.next()
				} else {
					break
				}
			}
			if p.cur().typ != tokRParen {
				return Expr{}, fmt.Errorf("expected ')' closing function %s", t.val)
			}
			p.next()
			return Expr{Kind: ExprCall, Func: t.val, Args: args}, nil
		}
		return Expr{Kind: ExprIdent, Ident: t.val}, nil
	}

	return Expr{}, fmt.Errorf("unexpected token %q at pos %d", t.val, t.pos)
}

// FormatPipeline serializes a PipelineAST back into clean canonical piped DSL text.
func FormatPipeline(ast *PipelineAST) string {
	if ast == nil {
		return ""
	}
	var lines []string
	if ast.Source != "" {
		lines = append(lines, ast.Source)
	}
	for _, st := range ast.Stages {
		switch st.Kind {
		case StageWhere:
			lines = append(lines, "| where "+formatExpr(st.Where.Expr))
		case StageSearch:
			if st.Search != nil {
				lines = append(lines, "| search "+strconv.Quote(st.Search.Term))
			}
		case StageJoin:
			if st.Join != nil {
				kind := st.Join.Kind
				if kind == "" {
					kind = "left_any"
				}
				lines = append(lines, fmt.Sprintf("| join kind=%s %s on %s == %s", kind, st.Join.TargetTable, st.Join.LeftField, st.Join.RightField))
			}
		case StageExtend:
			var parts []string
			for _, a := range st.Extend.Assignments {
				parts = append(parts, fmt.Sprintf("%s = %s", a.Alias, formatExpr(a.Expr)))
			}
			lines = append(lines, "| extend "+strings.Join(parts, ", "))
		case StageProject:
			var parts []string
			for _, f := range st.Project.Fields {
				if f.Alias != "" {
					parts = append(parts, fmt.Sprintf("%s = %s", f.Alias, formatExpr(f.Expr)))
				} else {
					parts = append(parts, formatExpr(f.Expr))
				}
			}
			lines = append(lines, "| project "+strings.Join(parts, ", "))
		case StageSummarize:
			var aggs []string
			for _, ag := range st.Summarize.Aggs {
				var argStrs []string
				for _, a := range ag.Args {
					argStrs = append(argStrs, formatExpr(a))
				}
				call := fmt.Sprintf("%s(%s)", ag.Func, strings.Join(argStrs, ", "))
				if ag.Func == "quantile" {
					call = fmt.Sprintf("quantile(%g)(%s)", ag.Quantile, strings.Join(argStrs, ", "))
				}
				if ag.Alias != "" {
					aggs = append(aggs, fmt.Sprintf("%s = %s", ag.Alias, call))
				} else {
					aggs = append(aggs, call)
				}
			}
			line := "| summarize " + strings.Join(aggs, ", ")
			if len(st.Summarize.By) > 0 {
				var groups []string
				for _, g := range st.Summarize.By {
					gStr := formatExpr(g.Expr)
					if g.BinInterval != "" {
						gStr = fmt.Sprintf("bin(%s, %s)", gStr, g.BinInterval)
					}
					if g.Alias != "" && g.BinInterval == "" {
						gStr = fmt.Sprintf("%s = %s", g.Alias, gStr)
					}
					groups = append(groups, gStr)
				}
				line += " by " + strings.Join(groups, ", ")
			}
			lines = append(lines, line)
		case StageSort:
			var parts []string
			for _, o := range st.Sort.Order {
				dir := "desc"
				if !o.Desc {
					dir = "asc"
				}
				parts = append(parts, fmt.Sprintf("%s %s", o.Field, dir))
			}
			lines = append(lines, "| sort by "+strings.Join(parts, ", "))
		case StageLimit:
			lines = append(lines, fmt.Sprintf("| limit %d", st.Limit.Count))
		}
	}
	return strings.Join(lines, "\n")
}

func formatExpr(e Expr) string {
	switch e.Kind {
	case ExprIdent:
		return e.Ident
	case ExprString:
		return strconv.Quote(e.Str)
	case ExprDuration:
		return e.Str
	case ExprNumber:
		if e.RawNum != "" {
			return e.RawNum
		}
		return strconv.FormatFloat(e.Num, 'f', -1, 64)
	case ExprBool:
		if e.Bool {
			return "true"
		}
		return "false"
	case ExprUnary:
		if e.Op == "is null" || e.Op == "is not null" {
			return fmt.Sprintf("%s %s", formatExpr(*e.Left), e.Op)
		}
		if e.Op == "not" {
			return "not (" + formatExpr(*e.Left) + ")"
		}
		return e.Op + formatExpr(*e.Left)
	case ExprIn:
		var items []string
		for _, it := range e.List {
			items = append(items, formatExpr(it))
		}
		return fmt.Sprintf("%s in (%s)", formatExpr(*e.Left), strings.Join(items, ", "))
	case ExprCall:
		var args []string
		for _, a := range e.Args {
			args = append(args, formatExpr(a))
		}
		return fmt.Sprintf("%s(%s)", e.Func, strings.Join(args, ", "))
	case ExprBinary:
		if e.Op == "or" {
			return fmt.Sprintf("(%s or %s)", formatExpr(*e.Left), formatExpr(*e.Right))
		}
		return fmt.Sprintf("%s %s %s", formatExpr(*e.Left), e.Op, formatExpr(*e.Right))
	default:
		return ""
	}
}

// ExtractChips derives interactive Visual Filter Pills from top-level ANDed `| where` clauses.
func ExtractChips(ast *PipelineAST) []FilterChip {
	if ast == nil {
		return nil
	}
	var chips []FilterChip
	idx := 0
	var collect func(e Expr)
	collect = func(e Expr) {
		if e.Kind == ExprBinary && e.Op == "and" && e.Left != nil && e.Right != nil {
			collect(*e.Left)
			collect(*e.Right)
			return
		}
		if chip, ok := exprToChip(e, idx+1); ok {
			idx++
			chips = append(chips, chip)
		}
	}

	for _, st := range ast.Stages {
		if st.Kind == StageWhere && st.Where != nil {
			collect(st.Where.Expr)
		}
	}
	return chips
}

func exprToChip(e Expr, seq int) (FilterChip, bool) {
	if e.Kind == ExprUnary && (e.Op == "is null" || e.Op == "is not null") && e.Left != nil && e.Left.Kind == ExprIdent {
		return FilterChip{
			ID:      fmt.Sprintf("chip-%d", seq),
			Field:   e.Left.Ident,
			Op:      e.Op,
			Value:   "",
			Enabled: true,
		}, true
	}
	if e.Kind == ExprIn && e.Left != nil && e.Left.Kind == ExprIdent {
		var vals []string
		for _, it := range e.List {
			vals = append(vals, literalToString(it))
		}
		return FilterChip{
			ID:      fmt.Sprintf("chip-%d", seq),
			Field:   e.Left.Ident,
			Op:      "in",
			Values:  vals,
			Value:   strings.Join(vals, ", "),
			Enabled: true,
		}, true
	}
	if e.Kind == ExprBinary && e.Left != nil && e.Right != nil && e.Left.Kind == ExprIdent && isLiteralExpr(*e.Right) {
		return FilterChip{
			ID:      fmt.Sprintf("chip-%d", seq),
			Field:   e.Left.Ident,
			Op:      e.Op,
			Value:   literalToString(*e.Right),
			Enabled: true,
		}, true
	}
	return FilterChip{}, false
}

// RemoveChipFromQuery parses the piped query, removes the exact AST filter predicate matching
// chipID (e.g. "chip-1") regardless of operator (`in (...)`, `==`, single/double quotes, compound `and`),
// and formats the updated AST back into clean Piped QL.
func RemoveChipFromQuery(pipedQuery, chipID string) (string, error) {
	ast, err := ParsePipeline(pipedQuery)
	if err != nil {
		return "", err
	}

	idx := 0
	var pruneExpr func(e Expr) (*Expr, bool)
	pruneExpr = func(e Expr) (*Expr, bool) {
		if e.Kind == ExprBinary && e.Op == "and" && e.Left != nil && e.Right != nil {
			newLeft, removedL := pruneExpr(*e.Left)
			newRight, removedR := pruneExpr(*e.Right)
			if newLeft == nil && newRight == nil {
				return nil, true
			}
			if newLeft == nil {
				return newRight, true
			}
			if newRight == nil {
				return newLeft, true
			}
			out := Expr{Kind: ExprBinary, Op: "and", Left: newLeft, Right: newRight}
			return &out, removedL || removedR
		}
		if _, ok := exprToChip(e, idx+1); ok {
			idx++
			curID := fmt.Sprintf("chip-%d", idx)
			if curID == chipID {
				return nil, true
			}
		}
		cp := e
		return &cp, false
	}

	var keptStages []Stage
	for _, st := range ast.Stages {
		if st.Kind == StageWhere && st.Where != nil {
			rem, _ := pruneExpr(st.Where.Expr)
			if rem != nil {
				keptStages = append(keptStages, Stage{
					Kind:  StageWhere,
					Where: &WhereStage{Expr: *rem},
				})
			}
			continue
		}
		keptStages = append(keptStages, st)
	}
	ast.Stages = keptStages
	return FormatPipeline(ast), nil
}

func isLiteralExpr(e Expr) bool {
	return e.Kind == ExprString || e.Kind == ExprNumber || e.Kind == ExprBool || e.Kind == ExprDuration
}

func literalToString(e Expr) string {
	switch e.Kind {
	case ExprString, ExprDuration:
		return e.Str
	case ExprNumber:
		if e.RawNum != "" {
			return e.RawNum
		}
		return strconv.FormatFloat(e.Num, 'f', -1, 64)
	case ExprBool:
		if e.Bool {
			return "true"
		}
		return "false"
	default:
		return formatExpr(e)
	}
}
