package sql

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

type tokenKind uint8

const (
	tokUnknown tokenKind = iota
	tokEOF
	tokIdent
	tokKeyword
	tokNumber
	tokString
	tokSymbol
)

type token struct {
	kind tokenKind
	text string
	pos  int
}

var sqlKeywords = map[string]bool{
	"SELECT": true, "FROM": true, "WHERE": true, "AND": true, "OR": true, "NOT": true,
	"GROUP": true, "BY": true, "ORDER": true, "ASC": true, "DESC": true, "LIMIT": true,
	"OFFSET": true, "AS": true, "IN": true, "BETWEEN": true, "IS": true, "NULL": true,
	"LIKE": true, "TRUE": true, "FALSE": true, "COUNT": true, "SUM": true, "AVG": true,
	"MIN": true, "MAX": true, "DISTINCT": true, "HAVING": true,
}

func lexSQL(src string) ([]token, error) {
	var toks []token
	for i := 0; i < len(src); {
		c, size := utf8.DecodeRuneInString(src[i:])
		switch {
		case unicode.IsSpace(c):
			i += size
		case strings.HasPrefix(src[i:], "--"):
			end := strings.IndexAny(src[i:], "\r\n")
			if end < 0 {
				end = len(src) - i
			}
			i += end
		case c == '\'':
			s, n, err := lexString(src, i)
			if err != nil {
				return nil, err
			}
			toks = append(toks, token{tokString, s, i})
			i += n
		case c == '"':
			end := strings.IndexByte(src[i+1:], '"')
			if end < 0 {
				return nil, fmt.Errorf("unterminated quoted identifier at %d", i)
			}
			name := src[i+1 : i+1+end]
			if !utf8.ValidString(name) {
				return nil, errInvalidIdent(name, i)
			}
			toks = append(toks, token{tokIdent, name, i})
			i += end + 2
		case isDigit(src[i]) || c == '.' && i+1 < len(src) && isDigit(src[i+1]):
			j := i + 1
			for j < len(src) && (isDigit(src[j]) || strings.ContainsRune(".eE", rune(src[j])) || (src[j] == '-' || src[j] == '+') && strings.ContainsRune("eE", rune(src[j-1]))) {
				j++
			}
			toks = append(toks, token{tokNumber, src[i:j], i})
			i = j
		case c == '_' || unicode.IsLetter(c) || c == utf8.RuneError && size == 1:
			j := i
			for j < len(src) {
				r, n := utf8.DecodeRuneInString(src[j:])
				if r == utf8.RuneError && n == 1 {
					return nil, errInvalidIdent(src[i:j+1], i)
				}
				if r != '_' && !unicode.IsLetter(r) && !(j > i && unicode.IsDigit(r)) {
					break
				}
				j += n
			}
			word := src[i:j]
			if up, ok := keyword(word); ok {
				toks = append(toks, token{tokKeyword, up, i})
			} else {
				toks = append(toks, token{tokIdent, word, i})
			}
			i = j
		default:
			for _, sym := range []string{"<=", ">=", "<>", "!=", "=", "<", ">", "(", ")", ",", "*", ";", "+", "-", "/", "%"} {
				if strings.HasPrefix(src[i:], sym) {
					toks = append(toks, token{tokSymbol, sym, i})
					i += len(sym)
					goto next
				}
			}
			return nil, fmt.Errorf("unexpected character %q at %d", c, i)
		next:
		}
	}
	return append(toks, token{kind: tokEOF, pos: len(src)}), nil
}

func isDigit(b byte) bool { return b >= '0' && b <= '9' }

// keyword returns word upper-cased if it is a keyword. Keywords fold in
// ASCII only: Unicode case rules would read ſum (long s) as SUM.
func keyword(word string) (string, bool) {
	up := make([]byte, len(word))
	for i := range len(word) {
		c := word[i]
		if c >= utf8.RuneSelf {
			return "", false
		}
		if 'a' <= c && c <= 'z' {
			c -= 'a' - 'A'
		}
		up[i] = c
	}
	return string(up), sqlKeywords[string(up)]
}

// errInvalidIdent rejects an identifier that is not valid UTF-8: as a
// column name or alias it would reach output that must be text.
func errInvalidIdent(name string, pos int) error {
	return fmt.Errorf("identifier %q at %d is not valid UTF-8", name, pos)
}

// lexString reads a single-quoted string where ” is an escaped quote.
func lexString(src string, start int) (string, int, error) {
	var b strings.Builder
	for i := start + 1; i < len(src); i++ {
		if src[i] != '\'' {
			b.WriteByte(src[i])
			continue
		}
		if i+1 < len(src) && src[i+1] == '\'' {
			b.WriteByte('\'')
			i++
			continue
		}
		return b.String(), i - start + 1, nil
	}
	return "", 0, fmt.Errorf("unterminated string at %d", start)
}
