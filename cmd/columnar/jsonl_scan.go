package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"unicode/utf8"
)

// The functions below walk the members of a JSON object that json.Valid has
// already accepted, so they only find where each key and value ends. That
// keeps key order, which a map would lose, at a fraction of the cost of
// json.Decoder's token API.

// eachMember calls fn with every key and raw value of the object in line.
func eachMember(line []byte, fn func(key string, raw []byte) error) error {
	if !json.Valid(line) {
		var v any
		if err := json.Unmarshal(line, &v); err != nil {
			return err
		}
		return fmt.Errorf("invalid JSON")
	}
	pos := skipSpace(line, 0)
	if line[pos] != '{' {
		return fmt.Errorf("not a JSON object")
	}
	pos = skipSpace(line, pos+1)
	for line[pos] != '}' {
		keyEnd := stringEnd(line, pos)
		key, err := jsonString(line[pos:keyEnd])
		if err != nil {
			return err
		}
		start := skipSpace(line, skipSpace(line, keyEnd)+1)
		end := valueEnd(line, start)
		if err := fn(key, line[start:end]); err != nil {
			return err
		}
		pos = skipSpace(line, end)
		if line[pos] == ',' {
			pos = skipSpace(line, pos+1)
		}
	}
	return nil
}

func skipSpace(b []byte, i int) int {
	for i < len(b) && (b[i] == ' ' || b[i] == '\t' || b[i] == '\n' || b[i] == '\r') {
		i++
	}
	return i
}

// stringEnd returns the offset just past the string starting at b[i].
func stringEnd(b []byte, i int) int {
	for i++; ; i++ {
		q := bytes.IndexByte(b[i:], '"')
		i += q
		slashes := 0
		for j := i - 1; b[j] == '\\'; j-- {
			slashes++
		}
		if slashes%2 == 0 {
			return i + 1
		}
	}
}

// valueEnd returns the offset just past the value starting at b[i].
func valueEnd(b []byte, i int) int {
	switch b[i] {
	case '"':
		return stringEnd(b, i)
	case '{', '[':
		depth := 0
		for {
			switch b[i] {
			case '"':
				i = stringEnd(b, i)
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1
				}
			}
			i++
		}
	}
	for i < len(b) && b[i] != ',' && b[i] != '}' && b[i] != ']' && b[i] != ' ' && b[i] != '\t' && b[i] != '\n' && b[i] != '\r' {
		i++
	}
	return i
}

// jsonString decodes a quoted JSON string, skipping encoding/json when
// there is nothing to unescape or replace.
func jsonString(raw []byte) (string, error) {
	inner := raw[1 : len(raw)-1]
	if bytes.IndexByte(inner, '\\') < 0 && utf8.Valid(inner) {
		return string(inner), nil
	}
	var s string
	err := json.Unmarshal(raw, &s)
	return s, err
}
