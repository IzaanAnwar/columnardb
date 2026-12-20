package exec

import (
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/plan"
)

// likeMatcher matches strings with a LIKE pattern. The first part is
// matched at the start and the last at the end when the pattern anchors
// them; each part between goes at its leftmost match after the previous
// one, which leaves the most room for those after it.
type likeMatcher struct {
	plan.LikePattern
}

var errLikeArgs = errors.New("LIKE needs a string pattern and an optional string escape")

// newLikeMatcher compiles a LIKE's pattern and optional escape, the
// constants of values.
func newLikeMatcher(values []any) (*likeMatcher, error) {
	var texts [2]string
	if len(values) == 0 || len(values) > len(texts) {
		return nil, errLikeArgs
	}
	for i, v := range values {
		s, ok := v.(string)
		if !ok {
			return nil, errLikeArgs
		}
		texts[i] = s
	}
	p, err := plan.ParseLike(texts[0], texts[1])
	if err != nil {
		return nil, err
	}
	return &likeMatcher{p}, nil
}

// literalMatcher is a prefix or substring match of the string in values
// as a LIKE.
func literalMatcher(op plan.Op, values []any) (*likeMatcher, error) {
	lit, ok := values[0].(string)
	if !ok || len(values) != 1 {
		return nil, errLikeArgs
	}
	if lit == "" {
		return &likeMatcher{}, nil
	}
	return &likeMatcher{plan.LikePattern{Parts: []plan.LikePart{{{Lit: lit}}}, AnchorStart: op == plan.OpPrefix}}, nil
}

func (m *likeMatcher) match(b []byte) bool { return m.matchString(peekString(b)) }

func (m *likeMatcher) matchString(s string) bool {
	parts := m.Parts
	if len(parts) == 0 {
		return !m.AnchorStart || len(s) == 0
	}
	if m.AnchorStart {
		n, ok := matchPrefix(parts[0], s)
		switch {
		case !ok:
			return false
		case len(parts) == 1 && m.AnchorEnd:
			return n == len(s)
		}
		s, parts = s[n:], parts[1:]
	}
	if m.AnchorEnd && len(parts) > 0 {
		n, ok := matchSuffix(parts[len(parts)-1], s)
		if !ok {
			return false
		}
		s, parts = s[:n], parts[:len(parts)-1]
	}
	for _, p := range parts {
		end, ok := findPart(p, s)
		if !ok {
			return false
		}
		s = s[end:]
	}
	return true
}

// matchPrefix matches p at the start of s and returns the length of the
// match.
func matchPrefix(p plan.LikePart, s string) (int, bool) {
	n := 0
	for _, t := range p {
		if t.IsAny {
			if n == len(s) {
				return 0, false
			}
			n += runeLen(s[n:])
			continue
		}
		if !strings.HasPrefix(s[n:], t.Lit) {
			return 0, false
		}
		n += len(t.Lit)
	}
	return n, true
}

// matchSuffix matches p at the end of s and returns where the match
// starts.
func matchSuffix(p plan.LikePart, s string) (int, bool) {
	end := len(s)
	for i := len(p) - 1; i >= 0; i-- {
		t := p[i]
		if t.IsAny {
			if end == 0 {
				return 0, false
			}
			_, w := utf8.DecodeLastRuneInString(s[:end])
			end -= w
			continue
		}
		if !strings.HasSuffix(s[:end], t.Lit) {
			return 0, false
		}
		end -= len(t.Lit)
	}
	return end, true
}

// findPart returns the end of p's leftmost match in s. A part that starts
// with text is looked for by that text; one that starts with _ is tried
// at every character.
func findPart(p plan.LikePart, s string) (int, bool) {
	for at := 0; at < len(s); at += runeLen(s[at:]) {
		if !p[0].IsAny {
			i := strings.Index(s[at:], p[0].Lit)
			if i < 0 {
				return 0, false
			}
			at += i
		}
		if n, ok := matchPrefix(p, s[at:]); ok {
			return at + n, true
		}
	}
	return 0, false
}

func runeLen(s string) int {
	if s[0] < utf8.RuneSelf {
		return 1
	}
	_, w := utf8.DecodeRuneInString(s)
	return w
}

// likeCodes returns the codes of d's entries that m matches, and whether
// there are any. It checks only the entries that can match: those with
// the pattern's leading text as a prefix when it has one, else those
// containing its longest text.
func (m *likeMatcher) likeCodes(d *format.Dict) (bitset.Bits, bool) {
	set := bitset.New(d.Len())
	found := false
	check := func(code int) {
		if m.match(d.Bytes(code)) {
			set.Set(code)
			found = true
		}
	}
	if lead := m.leadingText(); lead != "" {
		lo, hi := d.PrefixRange(lead)
		for c := lo; c < hi; c++ {
			check(c)
		}
		return set, found
	}
	if text := m.longestText(); text != "" {
		d.ContainsCodes([]byte(text), check)
		return set, found
	}
	for c := range d.Len() {
		check(c)
	}
	return set, found
}

func (m *likeMatcher) leadingText() string {
	if !m.AnchorStart || len(m.Parts) == 0 {
		return ""
	}
	return m.Parts[0][0].Lit
}

func (m *likeMatcher) longestText() string {
	var longest string
	for _, p := range m.Parts {
		for _, t := range p {
			if len(t.Lit) > len(longest) {
				longest = t.Lit
			}
		}
	}
	return longest
}
