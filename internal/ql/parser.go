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
	tokOp // ==, !=, >=, <=, >, <, =~, !~, =, +, -, *, /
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
		// Skip whitespace
		if unicode.IsSpace(rune(src[i])) {
			i++
			continue
		}
		// Skip // or -- line comments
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
			i++ // consume closing quote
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
				// e.g. !contains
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
				// Check duration suffix (ms, s, m, h, d)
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
				// Allow dotted identifiers like attributes.http.status_code or system.query_log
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

	// Optional leading pipe (if user writes "| where ..." against active dataset)
	if p.cur().typ == tokIdent {
		// Check if first ident is actually a stage keyword rather than a source table
		firstLower := strings.ToLower(p.cur().val)
		switch firstLower {
		case "where", "filter", "extend", "project", "select", "summarize", "stats", "sort", "order", "limit", "take", "top":
			// Implicit dataset source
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
		// Either `alias = expr` or `expr`
		if p.cur().typ == tokIdent && p.pos+1 < len(p.toks) && p.toks[p.pos+1].typ == tokOp && p.toks[p.pos+1].val == "=" {
			alias := p.next().val
			p.next() // '='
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
			p.next() // '='
		}

		if p.cur().typ != tokIdent {
			return nil, fmt.Errorf("expected aggregation function in summarize, got %q", p.cur().val)
		}
		fnName := p.next().val
		if p.cur().typ != tokLParen {
			return nil, fmt.Errorf("expected '(' after aggregation %s", fnName)
		}
		p.next() // '('

		spec := AggSpec{Alias: alias, Func: strings.ToLower(fnName)}

		// Support ClickHouse curried quantile(0.99)(col) syntax!
		if spec.Func == "quantile" || spec.Func == "quantiletdigest" {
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
				// Also support quantile(0.99, col) convenience syntax!
				p.next()
				argExpr, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				spec.Arg = &argExpr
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
				spec.Arg = &argExpr
				if p.cur().typ != tokRParen {
					return nil, fmt.Errorf("expected ')' after quantile column")
				}
				p.next()
			}
		} else {
			if p.cur().typ != tokRParen {
				argExpr, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				spec.Arg = &argExpr
			}
			if p.cur().typ != tokRParen {
				return nil, fmt.Errorf("expected ')' after %s", fnName)
			}
			p.next()
		}

		// Map p50 / p90 / p95 / p99 shorthands
		switch spec.Func {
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
			if spec.Arg != nil && spec.Arg.Kind == ExprIdent {
				spec.Alias = fmt.Sprintf("%s_%s", strings.ToLower(fnName), strings.ReplaceAll(spec.Arg.Ident, ".", "_"))
			} else {
				spec.Alias = strings.ToLower(fnName)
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
				if expr.Args[1].Kind == ExprDuration {
					gs.BinInterval = expr.Args[1].Str
				} else if expr.Args[1].Kind == ExprString {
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

func (p *parser) parseSort() (*SortStage, error) {
	st := &SortStage{}
	for {
		if p.cur().typ != tokIdent {
			return nil, fmt.Errorf("expected field name in sort, got %q", p.cur().val)
		}
		field := p.next().val
		desc := true // Default desc for telemetry triage unless asc specified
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

// Expression precedence: OR -> AND -> NOT -> Comparison -> Additive -> Multiplicative -> Primary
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

	// Check keyword comparison operators: in, contains, !contains, startsWith, has
	if p.cur().typ == tokIdent {
		kw := strings.ToLower(p.cur().val)
		switch kw {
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
		// Function call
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
				call := fmt.Sprintf("%s()", ag.Func)
				if ag.Func == "quantile" {
					argStr := ""
					if ag.Arg != nil {
						argStr = formatExpr(*ag.Arg)
					}
					call = fmt.Sprintf("quantile(%g)(%s)", ag.Quantile, argStr)
				} else if ag.Arg != nil {
					call = fmt.Sprintf("%s(%s)", ag.Func, formatExpr(*ag.Arg))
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
		return fmt.Sprintf("%s %s %s", formatExpr(*e.Left), e.Op, formatExpr(*e.Right))
	default:
		return ""
	}
}

// ExtractChips derives interactive Visual Filter Pills from top-level ANDed `| where` comparisons.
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
		if e.Kind == ExprIn && e.Left != nil && e.Left.Kind == ExprIdent {
			var vals []string
			for _, it := range e.List {
				vals = append(vals, literalToString(it))
			}
			idx++
			chips = append(chips, FilterChip{
				ID:      fmt.Sprintf("chip-%d", idx),
				Field:   e.Left.Ident,
				Op:      "in",
				Values:  vals,
				Value:   strings.Join(vals, ", "),
				Enabled: true,
			})
			return
		}
		if e.Kind == ExprBinary && e.Left != nil && e.Right != nil && e.Left.Kind == ExprIdent {
			if isLiteralExpr(*e.Right) {
				idx++
				chips = append(chips, FilterChip{
					ID:      fmt.Sprintf("chip-%d", idx),
					Field:   e.Left.Ident,
					Op:      e.Op,
					Value:   literalToString(*e.Right),
					Enabled: true,
				})
			}
		}
	}

	for _, st := range ast.Stages {
		if st.Kind == StageWhere && st.Where != nil {
			collect(st.Where.Expr)
		}
	}
	return chips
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
