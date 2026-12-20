package plan

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

// LikePattern is a LIKE pattern split at its % wildcards. A string
// matches when the parts match in order without overlapping, the first at
// its start unless the pattern begins with %, and the last at its end
// unless the pattern ends with %. With no parts, only the empty string
// matches a pattern without %, and every string matches one with %.
type LikePattern struct {
	Parts       []LikePart
	AnchorStart bool
	AnchorEnd   bool
}

// LikePart is the text between two % wildcards: literal text and _
// wildcards, each of which matches one code point.
type LikePart []LikeToken

// LikeToken is a run of literal text, or one _ when IsAny.
type LikeToken struct {
	Lit   string
	IsAny bool
}

// ParseLike parses pattern, in which escape, when not empty, makes the
// character after it literal. As in DuckDB, no character escapes by
// default, and escape must be empty or a single-byte character.
func ParseLike(pattern, escape string) (LikePattern, error) {
	esc, err := likeEscape(escape)
	if err != nil {
		return LikePattern{}, err
	}
	p := LikePattern{AnchorStart: true, AnchorEnd: true}
	var part LikePart
	var lit strings.Builder
	flushLit := func() {
		if lit.Len() > 0 {
			part = append(part, LikeToken{Lit: lit.String()})
			lit.Reset()
		}
	}
	for i := 0; i < len(pattern); {
		r, size := utf8.DecodeRuneInString(pattern[i:])
		switch {
		case esc >= 0 && r == esc:
			if i+size == len(pattern) {
				return LikePattern{}, fmt.Errorf("LIKE pattern %q ends with its escape character", pattern)
			}
			next, n := utf8.DecodeRuneInString(pattern[i+size:])
			lit.WriteRune(next)
			size += n
		case r == '%':
			flushLit()
			if i == 0 {
				p.AnchorStart = false
			}
			if i+size == len(pattern) {
				p.AnchorEnd = false
			}
			if len(part) > 0 {
				p.Parts = append(p.Parts, part)
				part = nil
			}
		case r == '_':
			flushLit()
			part = append(part, LikeToken{IsAny: true})
		default:
			lit.WriteString(pattern[i : i+size])
		}
		i += size
	}
	flushLit()
	if len(part) > 0 {
		p.Parts = append(p.Parts, part)
	}
	return p, nil
}

// likeEscape reads an escape, which DuckDB limits to one byte.
func likeEscape(escape string) (rune, error) {
	switch {
	case escape == "":
		return -1, nil
	case len(escape) == 1:
		return rune(escape[0]), nil
	}
	return 0, fmt.Errorf("a LIKE escape must be empty or one single-byte character, not %q", escape)
}

// Literal returns the text of a part of literals only, and whether it is
// one.
func (p LikePart) Literal() (string, bool) {
	var b strings.Builder
	for _, t := range p {
		if t.IsAny {
			return "", false
		}
		b.WriteString(t.Lit)
	}
	return b.String(), true
}
