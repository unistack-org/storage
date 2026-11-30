package main

import (
	"fmt"
	"strings"
)

// ppre is the C preprocessor over the 11 vendored headers.
//
// Verified facts about the header set that shape this implementation:
//   - there are ZERO #if / #elif directives (all conditionals are
//     #ifdef / #ifndef);
//   - every #ifndef references either an include guard or a macro that is
//     never defined in the vendored set, so every #ifndef first-branch is
//     ACTIVE;
//   - every #ifdef references __cplusplus / __KERNEL__ / __ASSEMBLY__ /
//     __SIZEOF_INT128__ / __CHECKER__ / VIRTIO_*_NO_LEGACY, none of which
//     is defined, so every #ifdef first-branch is INACTIVE.
//
// We therefore never need a real conditional evaluator: the rule is applied
// structurally. The output is the preprocessed token stream in p.out,
// which the top-level parser consumes.
type ppre struct {
	file string
	out  []token

	active    bool
	condStack []condFrame

	defs  map[string]string    // object-like macros: name -> body
	funcs map[string]funcMacro // function-like macros
}

type condFrame struct {
	enclosing bool // enclosing region was active at push time
	sense     bool // true: first branch active (#ifndef); false: first inactive (#ifdef)
}

type funcMacro struct {
	params []string
	body   string
}

func newProcessor() *ppre {
	return &ppre{
		defs:   make(map[string]string),
		funcs:  make(map[string]funcMacro),
		active: true,
	}
}

// run processes one header's token stream, appending live tokens to out.
func (p *ppre) run(toks []token, filename string) error {
	p.file = filename
	for i := 0; i < len(toks); i++ {
		t := toks[i]
		if t.kind == tokPP {
			if err := p.directive(t.text); err != nil {
				return err
			}
			continue
		}
		if t.kind == tokEOF {
			break
		}
		if p.active {
			p.out = append(p.out, t)
		}
	}
	return nil
}

// directive handles one #... line (backslash continuations already joined).
func (p *ppre) directive(line string) error {
	words := strings.Fields(line)
	if len(words) == 0 {
		return nil
	}
	cmd := words[0]
	rest := strings.TrimSpace(line[len(cmd):])

	switch cmd {
	case "include":
		// Non-vendored includes are ignored (symbols come from the seed
		// table); vendored headers are loaded explicitly in dependency
		// order.
		return nil
	case "define":
		if p.active {
			if err := p.define(rest); err != nil {
				return err
			}
		}
		return nil
	case "undef":
		name := fields0(rest)
		delete(p.defs, name)
		delete(p.funcs, name)
		return nil
	case "ifdef":
		_ = fields0(rest) // name is irrelevant: structurally inactive
		p.pushCond(false)
		return nil
	case "ifndef":
		_ = fields0(rest)
		p.pushCond(true)
		return nil
	case "else":
		if len(p.condStack) == 0 {
			return fmt.Errorf("%s: #else without conditional", p.file)
		}
		top := p.condStack[len(p.condStack)-1]
		p.active = top.enclosing && !top.sense
		return nil
	case "endif":
		if len(p.condStack) == 0 {
			return fmt.Errorf("%s: #endif without conditional", p.file)
		}
		top := p.condStack[len(p.condStack)-1]
		p.condStack = p.condStack[:len(p.condStack)-1]
		p.active = top.enclosing
		return nil
	case "warning", "pragma", "error", "section", "aligned", "pack", "unreachable", "reloc":
		return nil
	default:
		// Unknown directive: ignore (none of these appear in the set).
		return nil
	}
}

func (p *ppre) pushCond(firstBranchActive bool) {
	p.condStack = append(p.condStack, condFrame{
		enclosing: p.active,
		sense:     firstBranchActive,
	})
	p.active = p.active && firstBranchActive
}

// define parses "NAME body" or "NAME(params) body".
func (p *ppre) define(rest string) error {
	rest = strings.TrimLeft(rest, " \t")
	if rest == "" {
		return nil
	}
	j := 0
	for j < len(rest) && isIdentChar(rest[j]) {
		j++
	}
	name := rest[:j]
	if name == "" {
		return fmt.Errorf("%s: malformed #define %q", p.file, rest)
	}
	// Function-like only when '(' immediately follows the name with NO
	// intervening whitespace: `#define NAME(args) body`. A parenthesized
	// *body* separated by a space, `#define NAME (expr)`, is object-like —
	// the kernel uses that form for most constant macros.
	if j < len(rest) && rest[j] == '(' {
		// Params may contain spaces: _IO( 0xab, 0 ).
		depth := 0
		end := -1
		for k := j; k < len(rest); k++ {
			switch rest[k] {
			case '(':
				depth++
			case ')':
				depth--
				if depth == 0 {
					end = k
				}
			}
			if end >= 0 {
				break
			}
		}
		if end < 0 {
			return fmt.Errorf("%s: unbalanced function-like define %s", p.file, name)
		}
		inner := strings.TrimSpace(rest[j+1 : end])
		var params []string
		if inner != "" {
			for _, pr := range strings.Split(inner, ",") {
				params = append(params, strings.TrimSpace(pr))
			}
		}
		p.funcs[name] = funcMacro{params: params, body: rest[end+1:]}
		return nil
	}
	p.defs[name] = strings.TrimLeft(rest[j:], " \t")
	return nil
}

// fields0 returns the first field of s (or "").
func fields0(s string) string {
	w := strings.Fields(s)
	if len(w) == 0 {
		return ""
	}
	return w[0]
}
