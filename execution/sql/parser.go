package sql

import (
	"fmt"
	"strconv"
	"strings"
)

type tokKind int

const (
	tEOF tokKind = iota
	tIdent
	tKeyword
	tInt
	tString
	tSymbol
)

type token struct {
	kind tokKind
	text string // keywords upper case, identifiers lower case
	pos  int
}

// reserved keywords can never be names. Unreserved keywords are keywords
// only where the grammar expects one (UPDATE at the start of a statement,
// SET after the table name, ...) and plain names everywhere else, so adding
// a statement keyword never breaks an existing table or column name.
var (
	reserved = map[string]bool{
		"SELECT": true, "FROM": true, "WHERE": true, "JOIN": true, "INNER": true, "ON": true,
		"AND": true, "OR": true, "AS": true, "GROUP": true, "ORDER": true, "BY": true,
		"ASC": true, "DESC": true, "CREATE": true, "TABLE": true, "INSERT": true,
		"INTO": true, "VALUES": true,
	}
	unreserved = map[string]bool{
		"UPDATE": true, "SET": true, "DELETE": true,
		"BEGIN": true, "COMMIT": true, "ROLLBACK": true, "OF": true,
		"INDEX": true,
	}
)

// IsReserved reports whether word (any case) is a reserved keyword and so
// cannot name a table or column.
func IsReserved(word string) bool { return reserved[strings.ToUpper(word)] }

func lex(src string) ([]token, error) {
	var toks []token
	i := 0
	for i < len(src) {
		c := src[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case isLetter(c):
			start := i
			for i < len(src) && (isLetter(src[i]) || isDigit(src[i])) {
				i++
			}
			word := src[start:i]
			if up := strings.ToUpper(word); reserved[up] || unreserved[up] {
				toks = append(toks, token{tKeyword, up, start})
			} else {
				toks = append(toks, token{tIdent, strings.ToLower(word), start})
			}
		case isDigit(c):
			start := i
			for i < len(src) && isDigit(src[i]) {
				i++
			}
			toks = append(toks, token{tInt, src[start:i], start})
		case c == '\'':
			start := i
			i++
			var b strings.Builder
			for {
				if i >= len(src) {
					return nil, fmt.Errorf("sql: unterminated string at %d", start)
				}
				if src[i] == '\'' {
					if i+1 < len(src) && src[i+1] == '\'' {
						b.WriteByte('\'')
						i += 2
						continue
					}
					i++
					break
				}
				b.WriteByte(src[i])
				i++
			}
			toks = append(toks, token{tString, b.String(), start})
		default:
			start := i
			two := ""
			if i+1 < len(src) {
				two = src[i : i+2]
			}
			switch {
			case two == "<=" || two == ">=" || two == "<>" || two == "!=":
				if two == "!=" {
					two = "<>"
				}
				toks = append(toks, token{tSymbol, two, start})
				i += 2
			case strings.IndexByte("(),;*.=<>-+", c) >= 0:
				toks = append(toks, token{tSymbol, string(c), start})
				i++
			default:
				return nil, fmt.Errorf("sql: unexpected character %q at %d", c, i)
			}
		}
	}
	return append(toks, token{tEOF, "", len(src)}), nil
}

func isLetter(c byte) bool { return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') }
func isDigit(c byte) bool  { return c >= '0' && c <= '9' }

type parser struct {
	toks []token
	pos  int
}

// Parse parses exactly one statement, optionally followed by a semicolon.
func Parse(src string) (Statement, error) {
	toks, err := lex(src)
	if err != nil {
		return nil, err
	}
	p := &parser{toks: toks}
	st, err := p.statement()
	if err != nil {
		return nil, err
	}
	p.acceptSym(";")
	if t := p.peek(); t.kind != tEOF {
		return nil, p.errorf(t, "unexpected %q after statement", t.text)
	}
	return st, nil
}

func (p *parser) peek() token { return p.toks[p.pos] }
func (p *parser) next() token {
	t := p.toks[p.pos]
	if t.kind != tEOF {
		p.pos++
	}
	return t
}

func (p *parser) errorf(t token, format string, args ...any) error {
	where := fmt.Sprintf("at %d", t.pos)
	if t.kind == tEOF {
		where = "at end of input"
	}
	return fmt.Errorf("sql: %s %s", fmt.Sprintf(format, args...), where)
}

func (p *parser) acceptKw(kw string) bool {
	if t := p.peek(); t.kind == tKeyword && t.text == kw {
		p.pos++
		return true
	}
	return false
}

func (p *parser) expectKw(kw string) error {
	if !p.acceptKw(kw) {
		return p.errorf(p.peek(), "expected %s", kw)
	}
	return nil
}

func (p *parser) acceptSym(s string) bool {
	if t := p.peek(); t.kind == tSymbol && t.text == s {
		p.pos++
		return true
	}
	return false
}

func (p *parser) expectSym(s string) error {
	if !p.acceptSym(s) {
		return p.errorf(p.peek(), "expected %q", s)
	}
	return nil
}

// isName reports whether t can be used as a table, column or alias name:
// an identifier or an unreserved keyword.
func isName(t token) bool {
	return t.kind == tIdent || (t.kind == tKeyword && unreserved[t.text])
}

func (p *parser) ident() (string, error) {
	t := p.peek()
	if !isName(t) {
		return "", p.errorf(t, "expected identifier")
	}
	p.pos++
	return strings.ToLower(t.text), nil
}

func (p *parser) statement() (Statement, error) {
	switch {
	case p.acceptKw("SELECT"):
		return p.selectStmt()
	case p.acceptKw("CREATE"):
		if p.acceptKw("INDEX") {
			return p.createIndex()
		}
		return p.createTable()
	case p.acceptKw("INSERT"):
		return p.insert()
	case p.acceptKw("UPDATE"):
		return p.update()
	case p.acceptKw("DELETE"):
		return p.delete()
	case p.acceptKw("BEGIN"):
		return &TxnStmt{Op: TxnBegin}, nil
	case p.acceptKw("COMMIT"):
		return &TxnStmt{Op: TxnCommit}, nil
	case p.acceptKw("ROLLBACK"):
		return &TxnStmt{Op: TxnRollback}, nil
	}
	return nil, p.errorf(p.peek(), "expected a statement")
}

// createIndex parses the rest of CREATE INDEX name ON table (column).
func (p *parser) createIndex() (Statement, error) {
	name, err := p.ident()
	if err != nil {
		return nil, err
	}
	if err := p.expectKw("ON"); err != nil {
		return nil, err
	}
	table, err := p.ident()
	if err != nil {
		return nil, err
	}
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	col, err := p.ident()
	if err != nil {
		return nil, err
	}
	return &CreateIndex{Name: name, Table: table, Column: col}, p.expectSym(")")
}

func (p *parser) createTable() (Statement, error) {
	if err := p.expectKw("TABLE"); err != nil {
		return nil, err
	}
	name, err := p.ident()
	if err != nil {
		return nil, err
	}
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	ct := &CreateTable{Name: name}
	for {
		col, err := p.ident()
		if err != nil {
			return nil, err
		}
		typTok := p.peek()
		typ, err := p.ident()
		if err != nil {
			return nil, err
		}
		switch typ {
		case "int", "integer", "bigint":
			typ = "INT"
		case "varchar", "text":
			typ = "VARCHAR"
			if p.acceptSym("(") { // length is accepted but not enforced
				if t := p.next(); t.kind != tInt {
					return nil, p.errorf(t, "expected VARCHAR length")
				}
				if err := p.expectSym(")"); err != nil {
					return nil, err
				}
			}
		default:
			return nil, p.errorf(typTok, "unsupported type %q (INT or VARCHAR)", typ)
		}
		ct.Columns = append(ct.Columns, ColumnDef{Name: col, Type: typ})
		if !p.acceptSym(",") {
			break
		}
	}
	return ct, p.expectSym(")")
}

func (p *parser) insert() (Statement, error) {
	if err := p.expectKw("INTO"); err != nil {
		return nil, err
	}
	table, err := p.ident()
	if err != nil {
		return nil, err
	}
	ins := &Insert{Table: table}
	if p.acceptSym("(") {
		for {
			c, err := p.ident()
			if err != nil {
				return nil, err
			}
			ins.Columns = append(ins.Columns, c)
			if !p.acceptSym(",") {
				break
			}
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
	}
	if err := p.expectKw("VALUES"); err != nil {
		return nil, err
	}
	for {
		if err := p.expectSym("("); err != nil {
			return nil, err
		}
		var row []Expr
		for {
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			row = append(row, e)
			if !p.acceptSym(",") {
				break
			}
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		ins.Rows = append(ins.Rows, row)
		if !p.acceptSym(",") {
			return ins, nil
		}
	}
}

func (p *parser) update() (Statement, error) {
	table, err := p.ident()
	if err != nil {
		return nil, err
	}
	if err := p.expectKw("SET"); err != nil {
		return nil, err
	}
	up := &Update{Table: table}
	for {
		col, err := p.ident()
		if err != nil {
			return nil, err
		}
		if err := p.expectSym("="); err != nil {
			return nil, err
		}
		v, err := p.expr()
		if err != nil {
			return nil, err
		}
		up.Set = append(up.Set, Assignment{Column: col, Value: v})
		if !p.acceptSym(",") {
			break
		}
	}
	if p.acceptKw("WHERE") {
		if up.Where, err = p.expr(); err != nil {
			return nil, err
		}
	}
	return up, nil
}

func (p *parser) delete() (Statement, error) {
	if err := p.expectKw("FROM"); err != nil {
		return nil, err
	}
	table, err := p.ident()
	if err != nil {
		return nil, err
	}
	del := &Delete{Table: table}
	if p.acceptKw("WHERE") {
		if del.Where, err = p.expr(); err != nil {
			return nil, err
		}
	}
	return del, nil
}

func (p *parser) selectStmt() (Statement, error) {
	sel := &Select{}
	for {
		if p.acceptSym("*") {
			sel.Items = append(sel.Items, SelectItem{Star: true})
		} else {
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			item := SelectItem{Expr: e}
			if p.acceptKw("AS") {
				if item.Alias, err = p.ident(); err != nil {
					return nil, err
				}
			} else if isName(p.peek()) {
				item.Alias, _ = p.ident()
			}
			sel.Items = append(sel.Items, item)
		}
		if !p.acceptSym(",") {
			break
		}
	}
	if err := p.expectKw("FROM"); err != nil {
		return nil, err
	}
	var err error
	if sel.From, err = p.tableRef(); err != nil {
		return nil, err
	}
	inner := p.acceptKw("INNER")
	if p.acceptKw("JOIN") {
		j := &Join{}
		if j.Table, err = p.tableRef(); err != nil {
			return nil, err
		}
		if err := p.expectKw("ON"); err != nil {
			return nil, err
		}
		if j.On, err = p.expr(); err != nil {
			return nil, err
		}
		sel.Join = j
	} else if inner {
		return nil, p.errorf(p.peek(), "expected JOIN")
	}
	if p.acceptKw("WHERE") {
		if sel.Where, err = p.expr(); err != nil {
			return nil, err
		}
	}
	if p.acceptKw("GROUP") {
		if err := p.expectKw("BY"); err != nil {
			return nil, err
		}
		for {
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			sel.GroupBy = append(sel.GroupBy, e)
			if !p.acceptSym(",") {
				break
			}
		}
	}
	if p.acceptKw("ORDER") {
		if err := p.expectKw("BY"); err != nil {
			return nil, err
		}
		for {
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			item := OrderItem{Expr: e}
			if p.acceptKw("DESC") {
				item.Desc = true
			} else {
				p.acceptKw("ASC")
			}
			sel.OrderBy = append(sel.OrderBy, item)
			if !p.acceptSym(",") {
				break
			}
		}
	}
	if p.atAsOf() {
		p.pos += 2
		t := p.next()
		v, err := strconv.ParseUint(t.text, 10, 64)
		if err != nil {
			return nil, p.errorf(t, "commit number %s out of range", t.text)
		}
		sel.AsOf = &v
	}
	return sel, nil
}

// atAsOf reports whether the next tokens are AS OF <number>. OF is an
// unreserved keyword, so "AS of" without a number is an alias named of.
func (p *parser) atAsOf() bool {
	if p.pos+2 >= len(p.toks) {
		return false
	}
	a, b, c := p.toks[p.pos], p.toks[p.pos+1], p.toks[p.pos+2]
	return a.kind == tKeyword && a.text == "AS" && b.kind == tKeyword && b.text == "OF" && c.kind == tInt
}

func (p *parser) tableRef() (TableRef, error) {
	name, err := p.ident()
	if err != nil {
		return TableRef{}, err
	}
	ref := TableRef{Name: name, Alias: name}
	if p.atAsOf() {
		return ref, nil
	}
	if p.acceptKw("AS") {
		if ref.Alias, err = p.ident(); err != nil {
			return TableRef{}, err
		}
	} else if isName(p.peek()) {
		ref.Alias, _ = p.ident()
	}
	return ref, nil
}

// expr parses with precedence OR < AND < comparison < +,- < primary.
func (p *parser) expr() (Expr, error) {
	l, err := p.andExpr()
	if err != nil {
		return nil, err
	}
	for p.acceptKw("OR") {
		r, err := p.andExpr()
		if err != nil {
			return nil, err
		}
		l = &Binary{Op: "OR", L: l, R: r}
	}
	return l, nil
}

func (p *parser) andExpr() (Expr, error) {
	l, err := p.cmpExpr()
	if err != nil {
		return nil, err
	}
	for p.acceptKw("AND") {
		r, err := p.cmpExpr()
		if err != nil {
			return nil, err
		}
		l = &Binary{Op: "AND", L: l, R: r}
	}
	return l, nil
}

func (p *parser) cmpExpr() (Expr, error) {
	l, err := p.addExpr()
	if err != nil {
		return nil, err
	}
	if t := p.peek(); t.kind == tSymbol {
		switch t.text {
		case "=", "<>", "<", "<=", ">", ">=":
			p.pos++
			r, err := p.addExpr()
			if err != nil {
				return nil, err
			}
			return &Binary{Op: t.text, L: l, R: r}, nil
		}
	}
	return l, nil
}

// addExpr parses left-associative + and -. A '-' right after an operand is
// subtraction; elsewhere primary treats it as the sign of a literal.
func (p *parser) addExpr() (Expr, error) {
	l, err := p.primary()
	if err != nil {
		return nil, err
	}
	for {
		t := p.peek()
		if t.kind != tSymbol || (t.text != "+" && t.text != "-") {
			return l, nil
		}
		p.pos++
		r, err := p.primary()
		if err != nil {
			return nil, err
		}
		l = &Binary{Op: t.text, L: l, R: r}
	}
}

func (p *parser) primary() (Expr, error) {
	t := p.next()
	if isName(t) {
		t.kind, t.text = tIdent, strings.ToLower(t.text)
	}
	switch t.kind {
	case tInt:
		return parseInt(p, t, t.text)
	case tString:
		return &StrLit{V: t.text}, nil
	case tSymbol:
		switch t.text {
		case "-":
			n := p.next()
			if n.kind != tInt {
				return nil, p.errorf(n, "expected number after '-'")
			}
			return parseInt(p, n, "-"+n.text)
		case "(":
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			return e, p.expectSym(")")
		}
	case tIdent:
		if p.acceptSym("(") {
			return p.funcCall(t)
		}
		if p.acceptSym(".") {
			col, err := p.ident()
			if err != nil {
				return nil, err
			}
			return &ColumnRef{Table: t.text, Name: col}, nil
		}
		return &ColumnRef{Name: t.text}, nil
	}
	return nil, p.errorf(t, "expected expression, got %q", t.text)
}

func parseInt(p *parser, t token, text string) (Expr, error) {
	v, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return nil, p.errorf(t, "integer %s out of range", text)
	}
	return &IntLit{V: v}, nil
}

func (p *parser) funcCall(name token) (Expr, error) {
	f := &FuncCall{Name: strings.ToUpper(name.text)}
	switch f.Name {
	case "COUNT", "SUM", "MIN", "MAX":
	default:
		return nil, p.errorf(name, "unknown function %s", f.Name)
	}
	if p.acceptSym("*") {
		if f.Name != "COUNT" {
			return nil, p.errorf(name, "%s(*) is not allowed", f.Name)
		}
		f.Star = true
	} else {
		arg, err := p.expr()
		if err != nil {
			return nil, err
		}
		f.Arg = arg
	}
	return f, p.expectSym(")")
}
