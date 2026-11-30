package main

import (
	"fmt"
	"strings"
)

type tokKind int

const (
	tokEOF tokKind = iota
	tokIdent
	tokNum
	tokOp     // + - * / % | & ^ ~ ! ( ) { } , . : < > ; = [ ]
	tokString // "..."
	tokPP     // preprocessor directive line (#define, #if, ...)
	tokPPCont // a preprocessor line continued with a backslash
)

type token struct {
	kind  tokKind
	text  string // ident / op char / string content (unquoted) / pp line text
	num   uint64 // for tokNum
	isHex bool
}

// lex splits C source into tokens. Comments are dropped; preprocessor
// directive lines are emitted as single tokPP tokens whose text is the full
// directive (with continuations joined and the leading '#' stripped).
func lex(src string) ([]token, error) {
	var out []token
	i, line := 0, 0
	n := len(src)
	peek := func() (byte, bool) {
		if i < n {
			return src[i], true
		}
		return 0, false
	}
	eat := func() byte {
		c := src[i]
		i++
		if c == '\n' {
			line++
		}
		return c
	}
	for {
		c, ok := peek()
		if !ok {
			break
		}
		switch {
		case c == ' ' || c == '\t' || c == '\r':
			eat()
		case c == '\n':
			eat()
		case c == '/' && i+1 < n && src[i+1] == '*':
			i += 2
			for i+1 < n && !(src[i] == '*' && src[i+1] == '/') {
				if src[i] == '\n' {
					line++
				}
				i++
			}
			if i+1 >= n {
				return nil, fmt.Errorf("unterminated comment at line %d", line)
			}
			i += 2
		case c == '/' && i+1 < n && src[i+1] == '/':
			for i < n && src[i] != '\n' {
				eat()
			}
		case c == '"':
			eat()
			var b strings.Builder
			for i < n && src[i] != '"' {
				ch := eat()
				if ch == '\\' && i < n {
					b.WriteByte(eat())
				} else {
					b.WriteByte(ch)
				}
			}
			if i >= n {
				return nil, fmt.Errorf("unterminated string literal at line %d", line)
			}
			eat() // closing quote
			out = append(out, token{kind: tokString, text: b.String()})
		case c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_':
			// Identifier.
			j := i
			for j < n && isIdentChar(src[j]) {
				j++
			}
			out = append(out, token{kind: tokIdent, text: src[i:j]})
			i = j
		case c >= '0' && c <= '9' || (c == '0' && false):
			j := i
			isHex := false
			if j < n && src[j] == '0' && j+1 < n && (src[j+1] == 'x' || src[j+1] == 'X') {
				j += 2
				isHex = true
			}
			for j < n && (isHex && isHexDigit(src[j]) || !isHex && src[j] >= '0' && src[j] <= '9') {
				j++
			}
			for j < n && (src[j] == 'U' || src[j] == 'u' || src[j] == 'L' || src[j] == 'l' || src[j] == 'B' || src[j] == 'b') {
				j++
			}
			var v uint64
			if isHex {
				var err error
				v, err = parseHexUint(src[i:j])
				if err != nil {
					return nil, fmt.Errorf("line %d: %v", line, err)
				}
			} else {
				var err error
				v, err = parseDecUint(src[i:j])
				if err != nil {
					return nil, fmt.Errorf("line %d: %v", line, err)
				}
			}
			out = append(out, token{kind: tokNum, text: src[i:j], num: v, isHex: isHex})
			i = j
		case c == '#':
			// Preprocessor directive: read the logical line, splicing
			// backslash-newline continuations and skipping any block
			// comments (a #define's trailing /* ... */ may span to the
			// next line). Emit one tokPP with the text after '#'.
			eat() // '#'
			var b strings.Builder
			inComment := false
			for i < n {
				c2 := src[i]
				if inComment {
					if c2 == '*' && i+1 < n && src[i+1] == '/' {
						i += 2
						inComment = false
						continue
					}
					i++
					continue
				}
				if c2 == '\\' {
					if i+1 < n && src[i+1] == '\n' {
						i += 2 // splice
						continue
					}
					b.WriteByte(c2)
					i++
					continue
				}
				if c2 == '/' && i+1 < n && src[i+1] == '*' {
					inComment = true
					i += 2
					continue
				}
				if c2 == '\n' {
					i++
					break
				}
				b.WriteByte(c2)
				i++
			}
			out = append(out, token{kind: tokPP, text: strings.TrimSpace(b.String())})
		case c == '+', c == '-', c == '*', c == '/', c == '%', c == '|', c == '&',
			c == '^', c == '~', c == '!', c == '(', c == ')', c == '{', c == '}',
			c == ',', c == '.', c == ':', c == ';', c == '=', c == '[', c == ']',
			c == '<', c == '>':
			eat()
			out = append(out, token{kind: tokOp, text: string(c)})
		default:
			return nil, fmt.Errorf("line %d: unexpected character %q", line, c)
		}
	}
	out = append(out, token{kind: tokEOF})
	return out, nil
}

func isIdentChar(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_'
}

func isHexDigit(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F'
}

func parseHexUint(s string) (uint64, error) {
	if len(s) > 2 && (s[1] == 'x' || s[1] == 'X') {
		s = s[2:]
	}
	s = stripIntSuffix(s)
	var v uint64
	for _, c := range s {
		v <<= 4
		switch {
		case c >= '0' && c <= '9':
			v += uint64(c - '0')
		case c >= 'a' && c <= 'f':
			v += uint64(c-'a') + 10
		case c >= 'A' && c <= 'F':
			v += uint64(c-'A') + 10
		default:
			return 0, fmt.Errorf("bad hex literal %q", s)
		}
	}
	return v, nil
}

func parseDecUint(s string) (uint64, error) {
	s = stripIntSuffix(s)
	var v uint64
	for _, c := range s {
		v *= 10
		v += uint64(c - '0')
	}
	return v, nil
}

// stripIntSuffix removes C integer-suffix characters (U and L and their
// lowercase forms) from a numeric literal. The binary 'b'/'B' suffix is
// intentionally NOT stripped: 'b' is a valid hex digit and no binary
// (0b...) literals occur in the vendored headers, so stripping it would
// corrupt values such as 0x1b / 0xab.
func stripIntSuffix(s string) string {
	out := []byte(s[:0])
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == 'U' || c == 'u' || c == 'L' || c == 'l' {
			continue
		}
		out = append(out, c)
	}
	return string(out)
}
