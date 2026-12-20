package exec

import (
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// String functions follow DuckDB: strlen counts bytes, length code points
// (an invalid UTF-8 byte counting as one), regexp_replace replaces the
// first match, or every match with option 'g', of an RE2 pattern, which
// Go's regexp implements, and substring takes code points.

// stringCall is a bound call of a string function. Its argument is
// Args[0]; the others are constants, read here.
type stringCall struct {
	fn callFn
	// mapper computes a function whose results are strings.
	mapper stringMap
	// isNull is set when a NULL constant argument makes the result null.
	isNull bool
}

// stringMap is a function from a string to a string, which a dictionary
// column computes once per code.
type stringMap interface {
	// apply appends the result for src to dst.
	apply(dst, src []byte) []byte
}

func (c stringCall) resultType() schema.ColumnType {
	if c.fn == fnRegexpReplace || c.fn == fnSubstring {
		return schema.TypeString
	}
	return schema.TypeInt64
}

func isStringFn(name string) bool {
	return name == "strlen" || name == "length" || name == "regexp_replace" || name == "substring"
}

// bindStringCall reads a call of strlen, length, regexp_replace or
// substring.
func bindStringCall(c plan.Call) (stringCall, error) {
	name := plan.Name(c, nil)
	switch c.Fn {
	case "strlen", "length":
		if len(c.Args) != 1 {
			return stringCall{}, fmt.Errorf("%s takes 1 argument, not %d", c.Fn, len(c.Args))
		}
		if c.Fn == "strlen" {
			return stringCall{fn: fnStrlen}, nil
		}
		return stringCall{fn: fnLength}, nil
	case "substring":
		m, isNull, err := bindSubstring(c)
		if err != nil || isNull {
			return stringCall{fn: fnSubstring, isNull: isNull}, err
		}
		return stringCall{fn: fnSubstring, mapper: m}, nil
	case "regexp_replace":
	default:
		return stringCall{}, fmt.Errorf("function %s is not supported yet", c.Fn)
	}
	if len(c.Args) != 3 && len(c.Args) != 4 {
		return stringCall{}, fmt.Errorf("regexp_replace takes 3 or 4 arguments, not %d", len(c.Args))
	}
	consts := make([]string, 3)
	what := []string{"pattern", "replacement", "options"}
	for i, a := range c.Args[1:] {
		k, ok := a.(plan.Const)
		if ok && k.Value == nil {
			return stringCall{fn: fnRegexpReplace, isNull: true}, nil
		}
		s, isStr := k.Value.(string)
		if !ok || !isStr {
			return stringCall{}, fmt.Errorf("%s: the %s must be a string constant", name, what[i])
		}
		consts[i] = s
	}
	re, err := compileRewrite(consts[0], consts[1], consts[2])
	if err != nil {
		return stringCall{}, fmt.Errorf("%s: %w", name, err)
	}
	return stringCall{fn: fnRegexpReplace, mapper: re}, nil
}

// rewrite is a compiled regexp_replace.
type rewrite struct {
	re *regexp.Regexp
	// template is the replacement in the syntax of regexp.Expand.
	template []byte
	global   bool
}

// compileRewrite compiles a pattern, a replacement in which \0 to \9
// stand for the match and its groups and \\ for a backslash, and options
// among c (case-sensitive, the default), i (case-insensitive), s (. also
// matches a newline) and g (replace every match).
func compileRewrite(pattern, replacement, options string) (*rewrite, error) {
	r := &rewrite{}
	fold, dotNL := false, false
	for _, o := range options {
		switch o {
		case 'g':
			r.global = true
		case 'i':
			fold = true
		case 'c':
			fold = false
		case 's':
			dotNL = true
		default:
			return nil, fmt.Errorf("unsupported option %q: use c, i, s or g", o)
		}
	}
	var flags string
	if fold {
		flags += "i"
	}
	if dotNL {
		flags += "s"
	}
	if flags != "" {
		pattern = "(?" + flags + ")" + pattern
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, fmt.Errorf("invalid pattern: %w", err)
	}
	r.re = re
	if r.template, err = expandTemplate(replacement, re.NumSubexp()); err != nil {
		return nil, err
	}
	return r, nil
}

// expandTemplate translates a replacement from RE2's syntax, \1, into
// regexp.Expand's, ${1}, with a literal $ written $$.
func expandTemplate(replacement string, groups int) ([]byte, error) {
	var b strings.Builder
	for i := 0; i < len(replacement); i++ {
		c := replacement[i]
		switch {
		case c == '$':
			b.WriteString("$$")
		case c != '\\':
			b.WriteByte(c)
		case i+1 == len(replacement):
			return nil, fmt.Errorf("invalid replacement %q: \\ at its end", replacement)
		case replacement[i+1] == '\\':
			b.WriteByte('\\')
			i++
		case isDecimal(replacement[i+1]):
			g := int(replacement[i+1] - '0')
			if g > groups {
				return nil, fmt.Errorf("invalid replacement %q: \\%d, but the pattern has %d groups", replacement, g, groups)
			}
			fmt.Fprintf(&b, "${%d}", g)
			i++
		default:
			return nil, fmt.Errorf("invalid replacement %q: \\ must be followed by a digit or \\", replacement)
		}
	}
	return []byte(b.String()), nil
}

func isDecimal(c byte) bool { return c >= '0' && c <= '9' }

// apply appends to dst src with the pattern's first match, or every
// match, replaced.
func (r *rewrite) apply(dst, src []byte) []byte {
	if r.global {
		return append(dst, r.re.ReplaceAll(src, r.template)...)
	}
	m := r.re.FindSubmatchIndex(src)
	if m == nil {
		return append(dst, src...)
	}
	dst = append(dst, src[:m[0]]...)
	dst = r.re.Expand(dst, r.template, src, m)
	return append(dst, src[m[1]:]...)
}

// codeTable is the string of each code of a segment's dictionary: the
// dictionary's entry, or a map of another table's string, computed the
// first time a row asks for that code and kept for the segment.
type codeTable struct {
	dict *format.Dict
	// lits are the strings of the codes past dict's end.
	lits   [][]byte
	src    *codeTable
	mapper stringMap
	// at holds per code the index in ends of its string plus one, or 0
	// while it is not computed.
	at   []uint32
	ends []int
	data []byte
}

func (t *codeTable) len() int {
	if t.dict != nil {
		return t.dict.Len() + len(t.lits)
	}
	return t.src.len()
}

// isEntry reports whether code is an entry of the table's dictionary.
func (t *codeTable) isEntry(code int64) bool {
	return t.dict != nil && code < int64(t.dict.Len())
}

// reset makes t a map of src's strings, none computed yet.
func (t *codeTable) reset(src *codeTable, m stringMap) {
	t.src, t.mapper = src, m
	t.at = resize(t.at, src.len())
	clear(t.at)
	t.ends, t.data = t.ends[:0], t.data[:0]
}

// bytes returns the string of code, which must not be modified.
func (t *codeTable) bytes(code int64) []byte {
	if t.dict != nil {
		if n := int64(t.dict.Len()); code >= n {
			return t.lits[code-n]
		}
		return t.dict.Bytes(int(code))
	}
	j := t.at[code]
	if j == 0 {
		t.data = t.mapper.apply(t.data, t.src.bytes(code))
		t.ends = append(t.ends, len(t.data))
		j = uint32(len(t.ends))
		t.at[code] = j
	}
	start := 0
	if j > 1 {
		start = t.ends[j-2]
	}
	end := t.ends[j-1]
	return t.data[start:end:end]
}

// byteLen returns the length of code's string, which a dictionary knows
// without reading it.
func (t *codeTable) byteLen(code int64) int {
	if t.isEntry(code) {
		return t.dict.EntryLen(int(code))
	}
	return len(t.bytes(code))
}

// runeCounts memoises per code the length in code points of a table's
// strings, plus one, with 0 for not counted yet.
type runeCounts []uint32

func (r runeCounts) count(t *codeTable, code int64) int64 {
	n := r[code]
	if n == 0 {
		n = uint32(utf8.RuneCount(t.bytes(code))) + 1
		r[code] = n
	}
	return int64(n - 1)
}

// evalStringCall applies a string function to the strings of v, after
// aggregation; argIsNull says that v is null whatever the data.
func evalStringCall(c plan.Call, v *vector.Vector, argIsNull bool) (*vector.Vector, error) {
	sc, err := bindStringCall(c)
	if err != nil {
		return nil, err
	}
	isNull := sc.isNull || argIsNull
	if v.Type != schema.TypeString && !isNull {
		return nil, fmt.Errorf("%s: %s needs a string, not a %s value", plan.Name(c, nil), c.Fn, v.Type)
	}
	out := vector.New(sc.resultType(), v.N)
	for i := range v.N {
		if isNull || v.IsNull(i) {
			out.AppendNull()
			continue
		}
		s := v.Strs[i]
		switch sc.fn {
		case fnStrlen:
			out.AppendInt(int64(len(s)))
		case fnLength:
			out.AppendInt(int64(utf8.RuneCountInString(s)))
		default:
			out.AppendString(string(sc.mapper.apply(nil, []byte(s))))
		}
	}
	return out, nil
}
