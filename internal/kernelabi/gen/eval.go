package main

import (
	"fmt"
	"strconv"
	"strings"
)

// evToken is the re-lexed token used by the expression evaluator. The main
// lexer emits shift operators as two single-char ops; lexExpr merges them.
type evToken struct {
	kind string // "id", "num", "str", "op"
	text string
	num  uint64
}

// lexExpr re-tokenizes an expression string (as produced by tokenText or a
// macro body) into evTokens.
func lexExpr(s string) ([]evToken, error) {
	var out []evToken
	i := 0
	n := len(s)
	for i < n {
		c := s[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n':
			i++
		case c >= '0' && c <= '9':
			start := i
			isHex := false
			if s[i] == '0' && i+1 < n && (s[i+1] == 'x' || s[i+1] == 'X') {
				i += 2
				isHex = true
			}
			for i < n && (isHex && isHexDigit(s[i]) || !isHex && s[i] >= '0' && s[i] <= '9') {
				i++
			}
			k := i
			for k < n && (s[k] == 'U' || s[k] == 'u' || s[k] == 'L' || s[k] == 'l' || s[k] == 'B' || s[k] == 'b') {
				k++
			}
			raw := s[start:k]
			i = k
			var v uint64
			var err error
			if isHex {
				v, err = parseHexUint(raw)
			} else {
				v, err = parseDecUint(raw)
			}
			if err != nil {
				return nil, err
			}
			out = append(out, evToken{kind: "num", text: raw, num: v})
		case c == '"' || c == '\'':
			q := c
			i++
			var b strings.Builder
			for i < n && s[i] != q {
				ch := s[i]
				i++
				if ch == '\\' && i < n {
					b.WriteByte(s[i])
					i++
				} else {
					b.WriteByte(ch)
				}
			}
			if i >= n {
				return nil, fmt.Errorf("unterminated %c literal in %q", q, s)
			}
			i++ // closing quote
			out = append(out, evToken{kind: "str", text: b.String()})
		case (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_':
			j := i
			for j < n && isIdentChar(s[j]) {
				j++
			}
			out = append(out, evToken{kind: "id", text: s[i:j]})
			i = j
		case c == '<' && i+1 < n && s[i+1] == '<':
			out = append(out, evToken{kind: "op", text: "<<"})
			i += 2
		case c == '>' && i+1 < n && s[i+1] == '>':
			out = append(out, evToken{kind: "op", text: ">>"})
			i += 2
		default:
			out = append(out, evToken{kind: "op", text: string(c)})
			i++
		}
	}
	return out, nil
}

func renderTokens(toks []evToken) string {
	var b strings.Builder
	for i, t := range toks {
		if i > 0 {
			b.WriteByte(' ')
		}
		switch t.kind {
		case "id", "op":
			b.WriteString(t.text)
		case "num":
			b.WriteString(t.text)
		case "str":
			b.WriteByte('"')
			b.WriteString(t.text)
			b.WriteByte('"')
		}
	}
	return b.String()
}

// evaluator expands macros and evaluates C constant expressions.
type evaluator struct {
	p   *ppre
	pr  *parser
	lay *layout
	// enumVals lets an enum's `=` expression reference earlier entries of
	// the same enum (e.g. NLMSGERR_ATTR_MAX = __NLMSGERR_ATTR_MAX - 1).
	enumVals map[string]uint64
}

func newEvaluator(p *ppre, pr *parser) *evaluator {
	return &evaluator{p: p, pr: pr}
}

// eval fully expands macros, then evaluates the expression to a uint64.
func (ev *evaluator) eval(expr string) (uint64, error) {
	lazy, err := ev.expand(expr)
	if err != nil {
		return 0, err
	}
	return ev.evaluate(lazy)
}

func (ev *evaluator) layout() *layout {
	if ev.lay == nil {
		ev.lay = newLayout(ev.pr)
	}
	return ev.lay
}

func (ev *evaluator) expandAndEval(s string) (uint64, error) {
	lazy, err := ev.expand(s)
	if err != nil {
		return 0, err
	}
	return ev.evaluate(lazy)
}

// expand rewrites the expression with all macros resolved. Builtin
// function-like calls are evaluated inline; other function-like macros
// (runtime helpers such as vring_size) are textually substituted once.
func (ev *evaluator) expand(s string) (string, error) {
	toks, err := lexExpr(s)
	if err != nil {
		return "", err
	}
	var out []evToken
	i := 0
	for i < len(toks) {
		t := toks[i]
		if t.kind == "id" {
			if body, ok := ev.p.defs[t.text]; ok {
				sub, err := ev.expand(body)
				if err != nil {
					return "", err
				}
				st, err := lexExpr(sub)
				if err != nil {
					return "", err
				}
				out = append(out, st...)
				i++
				continue
			}
			// Standard kernel macros from non-vendored headers
			// (<linux/ioctl.h> etc.) that we evaluate as builtins even
			// though they are never #defined in our header set.
			if ev.isBuiltin(t.text) && i+1 < len(toks) && toks[i+1].kind == "op" && toks[i+1].text == "(" {
				args, stop, err := ev.collectArgs(i+1, toks)
				if err != nil {
					return "", err
				}
				v, isB := ev.callBuiltin(t.text, args)
				if !isB {
					return "", fmt.Errorf("builtin %q: bad arguments", t.text)
				}
				out = append(out, evToken{kind: "num", text: strconv.FormatUint(v, 10), num: v})
				i = stop + 1
				continue
			}
			if fm, ok := ev.p.funcs[t.text]; ok {
				// Function-like: the next token must be '('.
				if i+1 >= len(toks) || toks[i+1].kind != "op" || toks[i+1].text != "(" {
					out = append(out, t)
					i++
					continue
				}
				args, stop, err := ev.collectArgs(i+1, toks)
				if err != nil {
					return "", err
				}
				// Evaluate builtins directly.
				if v, isB := ev.callBuiltin(t.text, args); isB {
					out = append(out, evToken{kind: "num", text: strconv.FormatUint(v, 10), num: v})
				} else {
					// Textual substitution: replace params in the body with
					// the (already expanded) arguments, expand once.
					body := fm.body
					for k, name := range fm.params {
						if k >= len(args) {
							break
						}
						ae, err := ev.expand(args[k])
						if err != nil {
							return "", err
						}
						body = strings.ReplaceAll(body, name, "("+ae+")")
					}
					sub, err := ev.expand(body)
					if err != nil {
						return "", err
					}
					st, err := lexExpr(sub)
					if err != nil {
						return "", err
					}
					out = append(out, st...)
				}
				i = stop + 1
				continue
			}
			// Enum entry value from a partially-parsed enum (cross-reference
			// within the same enum).
			if v, ok := ev.enumVals[t.text]; ok {
				out = append(out, evToken{kind: "num", text: strconv.FormatUint(v, 10), num: v})
				i++
				continue
			}
			// Flat table of every enum entry (named or anonymous enums),
			// registered during parsing.
			if v, ok := ev.pr.enumValues[t.text]; ok {
				out = append(out, evToken{kind: "num", text: strconv.FormatUint(v, 10), num: v})
				i++
				continue
			}
		}
		out = append(out, t)
		i++
	}
	return renderTokens(out), nil
}

// collectArgs collects the top-level comma-separated argument texts of the
// call whose '(' is at index startIdx. It returns the texts and the index
// of the matching ')'.
func (ev *evaluator) collectArgs(startIdx int, toks []evToken) ([]string, int, error) {
	// startIdx is the call's own '('; begin just past it at depth 1 so the
	// opening paren never leaks into the first argument.
	depth := 1
	var args []string
	var cur strings.Builder
	for k := startIdx + 1; k < len(toks); k++ {
		t := toks[k]
		if t.kind != "op" {
			// Keep a space between consecutive identifier/number tokens
			// (e.g. "struct" + "vduse_dev_config") so the rendered argument
			// stays a valid type name.
			if cur.Len() > 0 {
				cur.WriteByte(' ')
			}
			cur.WriteString(renderTokens([]evToken{t}))
			continue
		}
		switch t.text {
		case "(":
			depth++
		case ")":
			depth--
			if depth == 0 {
				args = append(args, strings.TrimSpace(cur.String()))
				return args, k, nil
			}
		case ",":
			if depth == 1 {
				args = append(args, strings.TrimSpace(cur.String()))
				cur.Reset()
				continue
			}
		}
		cur.WriteString(t.text)
	}
	return nil, 0, fmt.Errorf("unbalanced call parentheses")
}

// callBuiltin evaluates the known built-in macro calls (asm/ioctl.h and
// linux/const.h helpers that are not vendored but whose semantics are
// standard).
// isBuiltin reports whether name is a kernel macro from a non-vendored
// header that we evaluate directly (see callBuiltin).
func (ev *evaluator) isBuiltin(name string) bool {
	switch name {
	case "sizeof", "__ALIGN_KERNEL", "__ALIGN_KERNEL_POWEROF2",
		"min", "max", "_IO", "_IOR", "_IOW", "_IOWR":
		return true
	}
	return false
}

func (ev *evaluator) callBuiltin(name string, args []string) (uint64, bool) {
	switch name {
	case "sizeof":
		if len(args) != 1 {
			return 0, false
		}
		v, err := ev.sizeofArg(args[0])
		if err != nil {
			return 0, false
		}
		return v, true
	case "__ALIGN_KERNEL", "__ALIGN_KERNEL_POWEROF2":
		if len(args) != 2 {
			return 0, false
		}
		a, err1 := ev.expandAndEval(args[0])
		b, err2 := ev.expandAndEval(args[1])
		if err1 != nil || err2 != nil {
			return 0, false
		}
		return alignUp(a, b), true
	case "min", "max":
		if len(args) != 2 {
			return 0, false
		}
		a, err1 := ev.expandAndEval(args[0])
		b, err2 := ev.expandAndEval(args[1])
		if err1 != nil || err2 != nil {
			return 0, false
		}
		if name == "min" {
			if a < b {
				return a, true
			}
			return b, true
		}
		if a > b {
			return a, true
		}
		return b, true
	case "_IO", "_IOR", "_IOW", "_IOWR":
		// _IOC encoding: dir<<30 | size<<16 | type<<8 | nr.
		//   _IO(type, nr)            size=0, dir=0
		//   _IOR(type, nr, size)     dir=2
		//   _IOW(type, nr, size)     dir=1
		//   _IOWR(type, nr, size)    dir=3
		// (size here is the sizeof of the third argument.)
		var dir uint64
		var typeArg, nrArg, sizeArg string
		switch name {
		case "_IO":
			if len(args) != 2 {
				return 0, false
			}
			typeArg, nrArg = args[0], args[1]
		default:
			if len(args) != 3 {
				return 0, false
			}
			typeArg, nrArg, sizeArg = args[0], args[1], args[2]
			switch name {
			case "_IOR":
				dir = 2
			case "_IOW":
				dir = 1
			case "_IOWR":
				dir = 3
			}
		}
		t, err := ev.expandAndEval(typeArg)
		if err != nil {
			return 0, false
		}
		nr, err := ev.expandAndEval(nrArg)
		if err != nil {
			return 0, false
		}
		var size uint64
		if sizeArg != "" {
			size, err = ev.sizeofArg(sizeArg)
			if err != nil {
				return 0, false
			}
		}
		return dir<<30 | size<<16 | (t&0xff)<<8 | (nr & 0xfff), true
	}
	return 0, false
}

// sizeofArg evaluates sizeof(typeexpr) for the type forms used by the
// vendored headers.
func (ev *evaluator) sizeofArg(s string) (uint64, error) {
	name := strings.Join(strings.Fields(s), " ")
	if name == "" {
		return 0, fmt.Errorf("sizeof: empty argument")
	}
	if strings.HasPrefix(name, "struct ") || strings.HasPrefix(name, "union ") {
		lname := strings.TrimPrefix(strings.TrimPrefix(name, "struct "), "union ")
		if lr, err := ev.layout().structSize(lname); err == nil {
			return lr.Size, nil
		}
		if lr, ok := seededStruct(lname); ok {
			return lr.Size, nil
		}
		return 0, fmt.Errorf("sizeof: unknown %s", name)
	}
	// Array suffix: sizeof(char[256]).
	if idx := strings.LastIndex(name, "["); idx >= 0 {
		elem := strings.TrimSpace(name[:idx])
		lenStr := strings.TrimSuffix(name[idx+1:], "]")
		e, err := ev.sizeofArg(elem)
		if err != nil {
			return 0, err
		}
		cnt, err := ev.expandAndEval(lenStr)
		if err != nil {
			return 0, err
		}
		return e * cnt, nil
	}
	// Pointer (any shape).
	if strings.HasSuffix(name, "*") || strings.Contains(name, " *") {
		return 8, nil
	}
	// Casts: sizeof((int) X) — strip a leading balanced-paren cast.
	if strings.HasPrefix(name, "(") {
		depth := 0
		for k, c := range name {
			switch c {
			case '(':
				depth++
			case ')':
				depth--
				if depth == 0 {
					if k < len(name)-1 {
						inner := strings.TrimSpace(name[k+1:])
						return ev.sizeofArg(inner)
					}
				}
			}
		}
	}
	if sz, _, ok := baseType(name); ok {
		return sz, nil
	}
	return 0, fmt.Errorf("sizeof: unknown type %q", name)
}

// ---------------------------------------------------------------------------
// Expression evaluation (precedence climbing) over the fully expanded,
// macro-free expression.
// ---------------------------------------------------------------------------

// value is a runtime value: a number or a string.
type value struct {
	isStr bool
	num   uint64
	str   string
}

func vNum(n uint64) value { return value{num: n} }
func vStr(s string) value { return value{isStr: true, str: s} }

func (v value) asNum() (uint64, error) {
	if v.isStr {
		return 0, fmt.Errorf("expected number, got string %q", v.str)
	}
	return v.num, nil
}

type evParser struct {
	toks []evToken
	pos  int
}

func (ev *evaluator) evaluate(s string) (uint64, error) {
	toks, err := lexExpr(s)
	if err != nil {
		return 0, err
	}
	p := &evParser{toks: toks, pos: 0}
	v, err := p.parseExpr()
	if err != nil {
		return 0, err
	}
	if p.pos != len(toks) {
		return 0, fmt.Errorf("trailing tokens at %d: %q", p.pos, toks[p.pos].text)
	}
	return v.asNum()
}

func (p *evParser) tok() evToken {
	if p.pos >= len(p.toks) {
		return evToken{kind: "eof"}
	}
	return p.toks[p.pos]
}
func (p *evParser) next() evToken {
	if p.pos >= len(p.toks) {
		return evToken{kind: "eof"}
	}
	t := p.toks[p.pos]
	p.pos++
	return t
}
func (p *evParser) isOp(s string) bool {
	t := p.tok()
	return t.kind == "op" && t.text == s
}

// Precedence (lowest to highest): | ^ & + - << >> * / % unary primary.
// Bitwise OR/XOR/AND are the lowest (C standard precedence); relational and
// logical operators are not expected in constant expressions here.

func (p *evParser) parseExpr() (value, error) {
	l, err := p.parseXor()
	if err != nil {
		return l, err
	}
	for p.isOp("|") {
		p.next()
		r, err := p.parseXor()
		if err != nil {
			return l, err
		}
		lv, rv, err := bothNum(l, r)
		if err != nil {
			return l, err
		}
		l = vNum(lv | rv)
	}
	return l, nil
}

func (p *evParser) parseXor() (value, error) {
	l, err := p.parseAnd()
	if err != nil {
		return l, err
	}
	for p.isOp("^") {
		p.next()
		r, err := p.parseAnd()
		if err != nil {
			return l, err
		}
		lv, rv, err := bothNum(l, r)
		if err != nil {
			return l, err
		}
		l = vNum(lv ^ rv)
	}
	return l, nil
}

func (p *evParser) parseAnd() (value, error) {
	l, err := p.parseShift()
	if err != nil {
		return l, err
	}
	for p.isOp("&") {
		p.next()
		r, err := p.parseShift()
		if err != nil {
			return l, err
		}
		lv, rv, err := bothNum(l, r)
		if err != nil {
			return l, err
		}
		l = vNum(lv & rv)
	}
	return l, nil
}

func (p *evParser) parseShift() (value, error) {
	l, err := p.parseAdd()
	if err != nil {
		return l, err
	}
	for p.isOp("<<") || p.isOp(">>") {
		op := p.next().text
		r, err := p.parseAdd()
		if err != nil {
			return l, err
		}
		lv, rv, err := bothNum(l, r)
		if err != nil {
			return l, err
		}
		if op == "<<" {
			l = vNum(lv << rv)
		} else {
			l = vNum(lv >> rv)
		}
	}
	return l, nil
}

func (p *evParser) parseAdd() (value, error) {
	l, err := p.parseMul()
	if err != nil {
		return l, err
	}
	for p.isOp("+") || p.isOp("-") {
		op := p.next().text
		r, err := p.parseMul()
		if err != nil {
			return l, err
		}
		lv, rv, err := bothNum(l, r)
		if err != nil {
			return l, err
		}
		if op == "+" {
			l = vNum(lv + rv)
		} else {
			l = vNum(lv - rv)
		}
	}
	return l, nil
}

func (p *evParser) parseMul() (value, error) {
	l, err := p.parseUnary()
	if err != nil {
		return l, err
	}
	for p.isOp("*") || p.isOp("/") || p.isOp("%") {
		op := p.next().text
		r, err := p.parseUnary()
		if err != nil {
			return l, err
		}
		lv, rv, err := bothNum(l, r)
		if err != nil {
			return l, err
		}
		switch op {
		case "*":
			l = vNum(lv * rv)
		case "/":
			if rv == 0 {
				return l, fmt.Errorf("division by zero")
			}
			l = vNum(lv / rv)
		case "%":
			if rv == 0 {
				return l, fmt.Errorf("modulo by zero")
			}
			l = vNum(lv % rv)
		}
	}
	return l, nil
}

func (p *evParser) parseUnary() (value, error) {
	switch {
	case p.isOp("-"):
		p.next()
		v, err := p.parseUnary()
		if err != nil {
			return v, err
		}
		n, err := v.asNum()
		if err != nil {
			return v, err
		}
		return vNum(0 - n), nil
	case p.isOp("+"):
		p.next()
		return p.parseUnary()
	case p.isOp("~"):
		p.next()
		v, err := p.parseUnary()
		if err != nil {
			return v, err
		}
		n, err := v.asNum()
		if err != nil {
			return v, err
		}
		return vNum(^n), nil
	case p.isOp("!"):
		p.next()
		v, err := p.parseUnary()
		if err != nil {
			return v, err
		}
		n, err := v.asNum()
		if err != nil {
			return v, err
		}
		if n == 0 {
			return vNum(1), nil
		}
		return vNum(0), nil
	}
	return p.parsePrimary()
}

func (p *evParser) parsePrimary() (value, error) {
	// String literal: a run of adjacent string tokens concatenates.
	if p.tok().kind == "str" {
		var s string
		for p.tok().kind == "str" {
			s += p.next().text
		}
		return vStr(s), nil
	}
	if p.isOp("(") {
		p.next()
		// Cast: (type)expr — if the contents between the parens are only
		// type tokens (idents, '*', '&'), skip them and evaluate the
		// expression that follows.
		save := p.pos
		if p.looksLikeType() {
			// p.pos is now at the matching ')'.
			p.next() // consume ')'
			return p.parseUnary()
		}
		p.pos = save
		v, err := p.parseExpr()
		if err != nil {
			return v, err
		}
		if !p.isOp(")") {
			return v, fmt.Errorf("missing ')'")
		}
		p.next()
		return v, nil
	}
	t := p.tok()
	switch t.kind {
	case "num":
		p.next()
		return vNum(t.num), nil
	case "id":
		p.next()
		return value{}, fmt.Errorf("unresolved identifier %q (macro expansion incomplete?)", t.text)
	}
	p.next()
	return value{}, fmt.Errorf("unexpected token %q in primary", t.text)
}

// looksLikeType scans from the current position (just after '(') for a
// balanced '(', requiring the contents to be only type tokens (idents,
// '*', '&'). On success p.pos is left at the matching ')'.
func (p *evParser) looksLikeType() bool {
	depth := 0
	for k := p.pos; k < len(p.toks); k++ {
		t := p.toks[k]
		switch {
		case t.kind == "op" && t.text == "(":
			depth++
		case t.kind == "op" && t.text == ")":
			if depth == 0 {
				p.pos = k
				return true
			}
			depth--
		case t.kind == "id":
			// Type keyword or name — allowed.
		case t.kind == "op" && (t.text == "*" || t.text == "&"):
			// Qualifier / pointer — allowed.
		case t.kind == "num":
			return false
		case t.kind == "str":
			return false
		default:
			return false
		}
	}
	return false
}

func bothNum(l, r value) (uint64, uint64, error) {
	lv, err := l.asNum()
	if err != nil {
		return 0, 0, err
	}
	rv, err := r.asNum()
	if err != nil {
		return 0, 0, err
	}
	return lv, rv, nil
}
