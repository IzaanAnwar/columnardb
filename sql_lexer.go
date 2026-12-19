package columnardb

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
	"MIN": true, "MAX": true,
}

func lexSQL(src string) ([]token, error) {
	var toks []token
	for i := 0; i < len(src); {
		c := rune(src[i])
		switch {
		case unicode.IsSpace(c):
			i++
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
		case unicode.IsDigit(c) || (c == '-' || c == '.') && i+1 < len(src) && unicode.IsDigit(rune(src[i+1])):
			j := i + 1
			for j < len(src) && (unicode.IsDigit(rune(src[j])) || strings.ContainsRune(".eE", rune(src[j])) || (src[j] == '-' || src[j] == '+') && strings.ContainsRune("eE", rune(src[j-1]))) {
				j++
			}
			toks = append(toks, token{tokNumber, src[i:j], i})
			i = j
		case c == '_' || unicode.IsLetter(c):
			j := i + 1
			for j < len(src) && (src[j] == '_' || unicode.IsLetter(rune(src[j])) || unicode.IsDigit(rune(src[j]))) {
				j++
			}
			word := src[i:j]
			if up := strings.ToUpper(word); sqlKeywords[up] {
				toks = append(toks, token{tokKeyword, up, i})
			} else if !utf8.ValidString(word) {
				return nil, errInvalidIdent(word, i)
			} else {
				toks = append(toks, token{tokIdent, word, i})
			}
			i = j
		default:
			for _, sym := range []string{"<=", ">=", "<>", "!=", "=", "<", ">", "(", ")", ",", "*", ";"} {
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
