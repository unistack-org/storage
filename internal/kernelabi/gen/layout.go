package main

import (
	"fmt"
	"strings"
)

// layoutResult holds the computed size/alignment of a type.
type layoutResult struct {
	Size     uint64
	Align    uint64
	Flexible bool // size excludes any flexible-array tail
}

// layout computes C sizes/alignments for all parsed structs and unions.
type layout struct {
	pr  *parser
	tab map[string]layoutResult // named aggregates only
}

// baseType is the (size, alignment) seed for a primitive C type.
func baseType(name string) (size, align uint64, ok bool) {
	switch name {
	case "__u8", "__s8", "char", "unsigned char", "signed char", "void":
		return 1, 1, true
	case "__u16", "__s16", "short", "unsigned short", "__le16", "__be16",
		"__sum16", "__wsum", "__virtio16", "__kernel_sa_family_t":
		return 2, 2, true
	case "__u32", "__s32", "int", "unsigned int", "__le32", "__be32",
		"__virtio32", "__poll_t":
		return 4, 4, true
	case "__u64", "__s64", "long", "unsigned long", "__le64", "__be64",
		"__virtio64", "__aligned_u64", "time_t":
		return 8, 8, true
	case "__u128", "__s128":
		return 16, 16, true
	default:
		// Pointer of any shape: 8/8.
		if name == "void *" || strings.HasSuffix(name, " *") || strings.HasSuffix(name, " *const") {
			return 8, 8, true
		}
		return 0, 0, false
	}
}

func newLayout(pr *parser) *layout {
	return &layout{pr: pr, tab: make(map[string]layoutResult)}
}

// seededStruct provides sizes for external types used by vendored headers
// but not vendored themselves.
func seededStruct(name string) (layoutResult, bool) {
	switch name {
	case "__kernel_timespec": // struct { __s64 tv_sec; long int tv_nsec; }
		return layoutResult{Size: 16, Align: 8}, true
	}
	return layoutResult{}, false
}

// structSize returns size/alignment/flex for a named aggregate (memoized).
func (l *layout) structSize(name string) (layoutResult, error) {
	if r, ok := l.tab[name]; ok {
		return r, nil
	}
	if _, ok := l.pr.structs[name]; !ok {
		if seeded, ok := seededStruct(name); ok {
			l.tab[name] = seeded
			return seeded, nil
		}
		return layoutResult{}, fmt.Errorf("unknown aggregate %q", name)
	}
	l.tab[name] = layoutResult{} // cycle guard
	r := l.layoutBody(l.pr.structs[name])
	l.tab[name] = r
	return r, nil
}

func alignUp(v, a uint64) uint64 {
	if a == 0 {
		return v
	}
	return (v + a - 1) / a * a
}

// layoutBody computes the layout of an aggregate from its members.
func (l *layout) layoutBody(def *TopDef) layoutResult {
	var (
		total    uint64
		maxAlign uint64
	)
	memberLRs := make([]layoutResult, 0, len(def.Members))
	for i := range def.Members {
		m := def.Members[i]
		label := def.Name + "/" + m.Name
		lr, err := l.memberType(&m, label)
		if err != nil {
			lr = layoutResult{} // unresolved: treated as zero-size; reported by the sanity pass
		}
		// Packed: member-level attribute, or a packed struct forces all
		// members to alignment 1.
		if m.packed || def.Packed {
			lr.Align = 1
		}
		if lr.Align == 0 {
			lr.Align = 1
		}
		memberLRs = append(memberLRs, lr)
		total = alignUp(total, lr.Align) + lr.Size
		if lr.Align > maxAlign {
			maxAlign = lr.Align
		}
	}

	if def.Kind == "union" {
		var usize, ualign uint64
		var uflex bool
		for _, lr := range memberLRs {
			if usize < lr.Size {
				usize = lr.Size
			}
			if ualign < lr.Align {
				ualign = lr.Align
			}
			if lr.Flexible {
				uflex = true
			}
		}
		if ualign == 0 {
			ualign = 1
		}
		return layoutResult{Size: usize, Align: ualign, Flexible: uflex}
	}

	if maxAlign == 0 {
		maxAlign = 1
	}
	return layoutResult{Size: alignUp(total, maxAlign), Align: maxAlign, Flexible: false}
}

// memberType resolves the layout of one member's base type.
func (l *layout) memberType(m *Member, label string) (layoutResult, error) {
	var elem layoutResult
	var err error
	switch {
	case m.agg != "":
		elem, err = l.structSize(m.ref)
		if err != nil {
			return layoutResult{}, fmt.Errorf("member %s: %w", label, err)
		}
	case m.base != "":
		if sz, al, ok := baseType(m.base); ok {
			elem = layoutResult{Size: sz, Align: al}
		} else {
			// Not a seeded primitive: maybe an aggregate name used without
			// the struct keyword. Try as a struct, else fail.
			elem, err = l.structSize(m.base)
			if err != nil {
				return layoutResult{}, fmt.Errorf("member %s: unknown type %q", label, m.base)
			}
		}
	default:
		// Flexible shorthand or empty type: zero-size, align 1.
		elem = layoutResult{Size: 0, Align: 1}
	}

	if m.flexible {
		// Flexible array: size 0, keep element alignment.
		return layoutResult{Size: 0, Align: elem.Align, Flexible: true}, nil
	}
	if m.arrayN > 0 {
		return layoutResult{Size: elem.Size * uint64(m.arrayN), Align: elem.Align}, nil
	}
	return elem, nil
}

// layoutAll computes layouts for every named struct/union (including
// anonymous nested ones) and returns the full table.
func (l *layout) layoutAll() map[string]layoutResult {
	for name := range l.pr.structs {
		_, _ = l.structSize(name)
	}
	for name := range l.pr.structs {
		_, _ = l.structSize(name) // second pass after cross-references settle
	}
	return l.tab
}
