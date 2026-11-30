package main

import (
	"fmt"
	"strings"
)

// ---------------------------------------------------------------------------
// Collected types.
// ---------------------------------------------------------------------------

// Type is a parsed member base type.
type Type struct {
	agg    string // "", "struct", "union"
	ref    string // aggregate name ("virtio_blk_geometry", "\x00anon...")
	base   string // "__u32", "char", "__virtio16", ...
	quals  []string
	arrayN int // -1 if not an array (init value)
	// flexible: flexible array member
	flexible bool
}

// Member is one struct/union field.
type Member struct {
	Type
	Name   string // "" for anonymous members
	packed bool   // trailing __attribute__((packed)) / __packed
}

// TopDef is a top-level struct/union/enum.
type TopDef struct {
	Kind    string // "struct" | "union" | "enum"
	Name    string
	Packed  bool // } __attribute__((packed))
	Members []Member
	Entries []enumEntry
}

type enumEntry struct {
	Name string
	Val  uint64
}

// ---------------------------------------------------------------------------
// Parser.
// ---------------------------------------------------------------------------

type parser struct {
	defs *ppre

	toks []token
	pos  int

	structs map[string]*TopDef
	enums   map[string]*TopDef

	// enumValues is a flat name -> value table of every enum entry
	// (named and anonymous enums alike), so the expression evaluator can
	// resolve constants like IORING_OP_NOP that are not macros.
	enumValues map[string]uint64

	// per-struct pack flags from `} __attribute__((packed));`
	packedMap map[string]bool

	lsize  map[string]uint64
	lalign map[string]uint64
}

func newParser(p *ppre) *parser {
	return &parser{
		defs:       p,
		toks:       p.out,
		structs:    make(map[string]*TopDef),
		enums:      make(map[string]*TopDef),
		enumValues: make(map[string]uint64),
		packedMap:  make(map[string]bool),
		lsize:      make(map[string]uint64),
		lalign:     make(map[string]uint64),
	}
}

func (pr *parser) tok() token { return pr.toks[pr.pos] }
func (pr *parser) advance() token {
	t := pr.toks[pr.pos]
	pr.pos++
	return t
}

func (pr *parser) isIdent(name string) bool {
	t := pr.tok()
	return t.kind == tokIdent && t.text == name
}
func (pr *parser) isOp(s string) bool {
	t := pr.tok()
	return t.kind == tokOp && t.text == s
}

// skipToSemicolon advances past the next ';'.
func (pr *parser) skipToSemicolon() {
	for pr.pos < len(pr.toks) {
		if pr.isOp(";") {
			pr.advance()
			return
		}
		pr.advance()
	}
}

// skipDecl skips one top-level declaration (typedef, extern, static inline,
// ...): identifiers up to '{' (balanced, e.g. inline function bodies) then
// to ';'.
func (pr *parser) skipDecl() {
	for pr.pos < len(pr.toks) {
		t := pr.toks[pr.pos]
		if t.kind == tokOp {
			switch t.text {
			case "{":
				if err := pr.skipBalancedBrace(); err != nil {
					// Should not happen in valid C; bail to EOF.
					pr.pos = len(pr.toks) - 1
					return
				}
				// A balanced `{...}` here is a function body (or similar)
				// with no trailing `;`; the declaration is complete.
				return
			case ";":
				pr.advance()
				return
			}
		}
		pr.advance()
	}
}

// skipBalancedBrace consumes a balanced { ... } starting at the current '{'.
func (pr *parser) skipBalancedBrace() error {
	if !pr.isOp("{") {
		return fmt.Errorf("expected '{' at token %d", pr.pos)
	}
	depth := 0
	for pr.pos < len(pr.toks) {
		t := pr.toks[pr.pos]
		pr.pos++
		if t.kind == tokOp {
			switch t.text {
			case "{":
				depth++
			case "}":
				depth--
				if depth == 0 {
					return nil
				}
			}
		}
	}
	return fmt.Errorf("unbalanced '{'")
}

// skipAttrParens consumes a balanced ( ... ) attribute starting at the
// current '(', returning whether the list contained the `packed` identifier.
// Unlike skipBalancedParen it inspects the tokens, because the packed keyword
// lives INSIDE the parens: __attribute__((packed)).
func (pr *parser) skipAttrParens() (bool, error) {
	if !pr.isOp("(") {
		return false, fmt.Errorf("expected '(' at token %d", pr.pos)
	}
	depth := 0
	contained := false
	for pr.pos < len(pr.toks) {
		t := pr.toks[pr.pos]
		pr.pos++
		switch t.kind {
		case tokOp:
			switch t.text {
			case "(":
				depth++
			case ")":
				depth--
				if depth == 0 {
					return contained, nil
				}
			}
		case tokIdent:
			if t.text == "packed" {
				contained = true
			}
		}
	}
	return contained, fmt.Errorf("unbalanced '('")
}

// skipBalancedParen consumes a balanced ( ... ) starting at the current '('.
func (pr *parser) skipBalancedParen() error {
	if !pr.isOp("(") {
		return fmt.Errorf("expected '(' at token %d", pr.pos)
	}
	depth := 0
	for pr.pos < len(pr.toks) {
		t := pr.toks[pr.pos]
		pr.pos++
		if t.kind == tokOp {
			switch t.text {
			case "(":
				depth++
			case ")":
				depth--
				if depth == 0 {
					return nil
				}
			}
		}
	}
	return fmt.Errorf("unbalanced '('")
}

// evalExpr delegates to the expression evaluator.
func (pr *parser) evalExpr(s string) (uint64, error) {
	return pr.evalExprWith(s, nil)
}

// evalExprWith evaluates s, exposing the in-progress enum entries
// (entryName -> value) to the evaluator for cross-references.
func (pr *parser) evalExprWith(s string, enumVals map[string]uint64) (uint64, error) {
	ev := newEvaluator(pr.defs, pr)
	ev.enumVals = enumVals
	return ev.eval(s)
}

// collect walks the whole preprocessed stream, recording top-level
// struct/union/enum definitions and skipping everything else.
func (pr *parser) collect() error {
	for pr.pos < len(pr.toks) {
		t := pr.tok()
		if t.kind != tokIdent {
			pr.advance()
			continue
		}
		switch t.text {
		case "typedef", "static", "inline", "void", "extern", "struct", "union", "enum":
			// struct/union/enum handled in parseTop; the rest skipped.
			if t.text == "struct" || t.text == "union" || t.text == "enum" {
				if err := pr.parseTop(); err != nil {
					return err
				}
			} else {
				pr.skipDecl()
			}
		default:
			pr.advance()
		}
	}
	return nil
}

// parseTop parses one top-level declaration whose first token is
// struct/union/enum (at pr.tok()).
func (pr *parser) parseTop() error {
	kind := pr.advance().text // struct | union | enum

	if kind == "enum" {
		return pr.parseTopEnum()
	}

	// Optional `__attribute__(...)` / `__packed` between keyword and name.
	if pr.isIdent("__attribute__") {
		pr.advance()
		if pr.isOp("(") {
			if err := pr.skipBalancedParen(); err != nil {
				return err
			}
		}
		if pr.isIdent("packed") {
			pr.advance()
		}
	}

	name := ""
	if pr.tok().kind == tokIdent {
		name = pr.advance().text
	}

	if !pr.isOp("{") {
		// Declaration only (e.g. `struct foo *bar;`) — skip to ';'.
		pr.skipToSemicolon()
		return nil
	}

	def := &TopDef{Kind: kind, Name: name}
	if err := pr.parseAggregateBody(def); err != nil {
		return err
	}

	// Trailing `__attribute__((packed))` (virtio_blk_config, nbd_request)
	// or bare `__packed`.
	for pr.isIdent("__attribute__") || pr.isIdent("__packed") {
		if pr.isIdent("__packed") {
			def.Packed = true
			pr.advance()
			continue
		}
		pr.advance() // __attribute__
		if pr.isOp("(") {
			contained, err := pr.skipAttrParens()
			if err != nil {
				return err
			}
			if contained {
				def.Packed = true
			}
		}
	}
	if pr.isOp(";") {
		pr.advance()
	}
	if name != "" {
		if old, exists := pr.structs[name]; exists {
			// Re-definition: extend members (not used by the set, be safe).
			def.Members = append(old.Members, def.Members...)
			def.Packed = def.Packed || old.Packed
		}
		pr.structs[name] = def
		if def.Packed {
			pr.packedMap[name] = true
		}
	}
	return nil
}

func (pr *parser) parseTopEnum() error {
	name := ""
	if pr.tok().kind == tokIdent {
		name = pr.advance().text
	}
	if !pr.isOp("{") {
		pr.skipToSemicolon()
		return nil
	}
	pr.advance() // '{'
	def := &TopDef{Kind: "enum", Name: name}
	var next uint64
	// working set of already-parsed entries so later `=` expressions can
	// reference earlier entries of the same enum.
	working := map[string]uint64{}
	for {
		if pr.isOp("}") {
			pr.advance()
			break
		}
		if pr.tok().kind != tokIdent {
			return fmt.Errorf("enum %s: unexpected token %q", nameOrAnon(name), pr.tok().text)
		}
		entryName := pr.advance().text
		var val uint64
		if pr.isOp("=") {
			pr.advance()
			expr := pr.takeExprText()
			v, err := pr.evalExprWith(expr, working)
			if err != nil {
				return fmt.Errorf("enum %s.%s: %w", nameOrAnon(name), entryName, err)
			}
			val = v
		} else {
			val = next
		}
		working[entryName] = val
		next = val + 1
		def.Entries = append(def.Entries, enumEntry{Name: entryName, Val: val})
		pr.enumValues[entryName] = val
		switch {
		case pr.isOp(","):
			pr.advance()
		case pr.isOp("}"):
			// Closing brace: leave it for the loop-top check to consume and
			// break (advancing here would overshoot into `name;` / `;`).
		default:
			return fmt.Errorf("enum %s: expected ',' or '}' after %s", nameOrAnon(name), entryName)
		}
	}
	// Trailing `} name;` (named enum) or `};`.
	if pr.tok().kind == tokIdent {
		pr.advance()
	}
	if pr.isOp(";") {
		pr.advance()
	}
	if name != "" {
		pr.enums[name] = def
	}
	return nil
}

func nameOrAnon(name string) string {
	if name == "" {
		return "<anon>"
	}
	return name
}

// takeExprText consumes tokens up to a top-level ',' or '}' and returns them
// as a source string for the expression evaluator.
func (pr *parser) takeExprText() string {
	var b strings.Builder
	depth := 0
	for pr.pos < len(pr.toks) {
		t := pr.toks[pr.pos]
		if t.kind == tokOp {
			switch t.text {
			case "(", "[":
				depth++
			case ")", "]":
				if depth == 0 {
					// A top-level ')' ends a captured (expr); a top-level
					// ']' ends a captured array length.
					return b.String()
				}
				depth--
			case ",":
				if depth == 0 {
					return b.String()
				}
			case "}":
				if depth == 0 {
					return b.String()
				}
			case ";":
				// Defensive: an enum entry expression should never contain a
				// top-level ';', but stop rather than swallowing the rest.
				return b.String()
			}
		}
		b.WriteString(tokenText(t))
		pr.advance()
	}
	return b.String()
}

// tokenText renders a token back to source text for the evaluator.
func tokenText(t token) string {
	switch t.kind {
	case tokIdent:
		return t.text
	case tokNum:
		return t.text
	case tokString:
		return "\"" + t.text + "\""
	case tokOp:
		// The main lexer emits `<<`/`>>` as two single-char `<`/`>` ops.
		// Render those bare so lexExpr re-merges them into a shift op;
		// relational `</>` are not part of the constant expressions here.
		switch t.text {
		case "<", ">":
			return t.text
		default:
			return " " + t.text + " "
		}
	default:
		return ""
	}
}

// parseAggregateBody parses the { members ... } of a struct/union.
func (pr *parser) parseAggregateBody(def *TopDef) error {
	pr.advance() // '{'
	for {
		if pr.isOp("}") {
			pr.advance()
			return nil
		}
		m, err := pr.parseMember()
		if err != nil {
			return err
		}
		def.Members = append(def.Members, m)
	}
}

// parseMember parses one struct/union member declaration up to its ';'.
func (pr *parser) parseMember() (Member, error) {
	var m Member
	ty, err := pr.parseType()
	if err != nil {
		return m, err
	}
	// Trailing aggregate attribute: `union { ... } __attribute__((packed));`
	// or `} __packed;` (attribute directly after the type, before the name
	// or ';').
	if pr.isIdent("__attribute__") || pr.isIdent("__packed") {
		if pr.isIdent("__packed") {
			m.packed = true
			pr.advance()
		} else {
			pr.advance() // __attribute__
			if pr.isOp("(") {
				contained, err := pr.skipAttrParens()
				if err != nil {
					return m, err
				}
				if contained {
					m.packed = true
				}
			}
		}
	}
	m.Type = ty
	// Member name.
	if pr.tok().kind == tokIdent {
		m.Name = pr.advance().text
	}
	// Bitfield colon? (not in the set; treat ':' as member end.)
	if pr.isOp(":") {
		pr.advance()
		pr.advance() // width
	}
	// Array suffixes: [N], [], [MACRO], [sizeof(...)]
	if pr.isOp("[") {
		pr.advance()
		switch {
		case pr.isOp("]"):
			m.flexible = true
			pr.advance()
		case pr.tok().kind == tokNum:
			m.arrayN = int(pr.advance().num)
			pr.advance() // ']'
		case pr.isOp("("):
			// (expr) as length: sizeof(...) or a macro expanding to a number.
			expr := pr.takeExprText() // consumes through ')'
			if !pr.isOp("]") {
				return m, fmt.Errorf("member %s: bad array suffix", m.Name)
			}
			pr.advance()
			v, err := pr.evalExpr(expr)
			if err != nil {
				return m, err
			}
			m.arrayN = int(v)
		default:
			// Macro name: `__u8 x[VDUSE_NAME_MAX]`.
			expr := pr.takeExprText()
			if !pr.isOp("]") {
				return m, fmt.Errorf("member %s: bad array suffix", m.Name)
			}
			pr.advance()
			v, err := pr.evalExpr(expr)
			if err != nil {
				return m, err
			}
			m.arrayN = int(v)
		}
	}
	// Trailing attribute on the member: __attribute__((packed)) / __packed.
	if pr.isIdent("__attribute__") || pr.isIdent("__packed") {
		if pr.isIdent("__packed") {
			m.packed = true
			pr.advance()
		} else {
			pr.advance() // __attribute__
			if pr.isOp("(") {
				contained, err := pr.skipAttrParens()
				if err != nil {
					return m, err
				}
				if contained {
					m.packed = true
				}
			}
		}
	}
	if !pr.isOp(";") {
		ctx := ""
		for j := pr.pos - 3; j < pr.pos+3 && j < len(pr.toks); j++ {
			if j >= 0 {
				ctx += pr.toks[j].text + " "
			}
		}
		return m, fmt.Errorf("member %s: expected ';' at %q [ctx: %s]", m.Name, pr.tok().text, ctx)
	}
	pr.advance()
	return m, nil
}

// parseType parses a type designator at the current position.
func (pr *parser) parseType() (Type, error) {
	var ty Type
	ty.arrayN = -1
	for {
		switch {
		case pr.isIdent("const"), pr.isIdent("volatile"):
			ty.quals = append(ty.quals, pr.advance().text)
			continue
		case pr.isIdent("__bitwise"), pr.isIdent("__bitwise__"):
			pr.advance()
			continue
		case pr.isIdent("__packed"):
			pr.advance()
			continue
		case pr.isIdent("__aligned"):
			pr.advance()
			if pr.isOp("(") {
				if err := pr.skipBalancedParen(); err != nil {
					return ty, err
				}
			}
			continue
		case pr.isIdent("__attribute__"):
			pr.advance()
			if pr.isOp("(") {
				if err := pr.skipBalancedParen(); err != nil {
					return ty, err
				}
			}
			continue
		case pr.isIdent("struct"), pr.isIdent("union"):
			agg := pr.advance().text
			// `struct packed` — an attribute in type position? Not in set;
			// but handle: after `struct` comes either a name or '{'.
			if pr.isIdent("packed") {
				pr.advance()
				continue
			}
			// Optional tag name before an inline body: `struct foo { ... } x;`
			tag := ""
			if pr.tok().kind == tokIdent {
				tag = pr.advance().text
			}
			if pr.isOp("{") {
				// Inline aggregate (named or anonymous): parse body recursively.
				inner := &TopDef{Kind: agg}
				if err := pr.parseAggregateBody(inner); err != nil {
					return ty, err
				}
				syn := tag
				if syn == "" {
					syn = "\x00anon" + agg + fmt.Sprintf("%d", len(pr.structs))
				}
				inner.Name = syn
				if old, ok := pr.structs[syn]; ok {
					inner.Members = append(old.Members, inner.Members...)
					inner.Packed = inner.Packed || old.Packed
				}
				pr.structs[syn] = inner
				ty.agg, ty.ref = agg, syn
				return ty, nil
			}
			// Named reference (forward decl / defined elsewhere): `struct foo x;`
			ty.agg, ty.ref = agg, tag
			return ty, nil
		case pr.tok().kind == tokIdent:
			name := pr.advance().text
			// __DECLARE_FLEX_ARRAY(struct X, name) — a member shorthand.
			if name == "__DECLARE_FLEX_ARRAY" && pr.isOp("(") {
				// Consume (struct X, ) and mark as flexible; the member name
				// comes after the closing paren.
				pr.advance() // '('
				// expect: struct X , ')'
				if pr.isIdent("struct") {
					pr.advance()
					if pr.tok().kind == tokIdent {
						pr.advance() // X
					}
				}
				if pr.isOp(",") {
					pr.advance()
					// The member name follows the comma
					// (e.g. __DECLARE_FLEX_ARRAY(struct io_uring_buf, bufs)).
					if pr.tok().kind == tokIdent {
						pr.advance()
					}
				}
				if !pr.isOp(")") {
					return ty, fmt.Errorf("__DECLARE_FLEX_ARRAY: expected ')' at %q", pr.tok().text)
				}
				pr.advance()
				// This member is a flexible array of the referenced struct.
				ty.flexible = true
				// The reference type is the struct X above; the layout engine
				// treats it as size 0. We do not record ref (not needed).
				return ty, nil
			}
			// Multi-word bare C types: unsigned/signed + (char|short|int|long).
			if (name == "unsigned" || name == "signed") && pr.tok().kind == tokIdent {
				name = name + " " + pr.advance().text
			}
			// `long long` -> 8-byte word type.
			if name == "long" && pr.isIdent("long") {
				name = "long " + pr.advance().text
			}
			// Pointer suffix: `vring_desc_t *` / `char *`.
			for pr.isOp("*") {
				pr.advance()
				name += " *"
			}
			ty.base = name
			return ty, nil
		default:
			return ty, fmt.Errorf("unexpected token in type position: %q", pr.tok().text)
		}
	}
}
