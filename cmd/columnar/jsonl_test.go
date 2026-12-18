package main

import (
	"encoding/json"
	"reflect"
	"testing"
)

// eachMember must see the same members encoding/json does, in the order
// written.
func TestEachMember_MatchesEncodingJSON(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		line    string
		keys    []string
		wantErr bool
	}{
		{"empty object", `{}`, nil, false},
		{"spaced", " { \"a\" : 1 ,\t\"b\":\"x\" } ", []string{"a", "b"}, false},
		{"escaped quotes and backslashes", `{"a\"b":"c\\","d":"e\\\"f"}`, []string{`a"b`, "d"}, false},
		{"unicode escapes", `{"\u00e9":"\u4e1c","x":"\ud83d\ude00"}`, []string{"é", "x"}, false},
		{"nested with tricky strings", `{"n":{"s":"}]\"{","a":[1,{"b":[]}]},"z":null}`, []string{"n", "z"}, false},
		{"literals and numbers", `{"t":true,"f":false,"n":null,"i":-12,"e":1.5e-3}`, []string{"t", "f", "n", "i", "e"}, false},
		{"invalid utf8", "{\"a\":\"\xff\"}", []string{"a"}, false},
		{"not an object", `[1,2]`, nil, true},
		{"truncated", `{"a":1`, nil, true},
		{"trailing text", `{"a":1} x`, nil, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var keys []string
			got := map[string]any{}
			err := eachMember([]byte(tt.line), func(key string, raw []byte) error {
				keys = append(keys, key)
				var v any
				if err := json.Unmarshal(raw, &v); err != nil {
					t.Fatalf("value %q of %q is not a whole JSON value: %v", raw, key, err)
				}
				got[key] = v
				return nil
			})
			if (err != nil) != tt.wantErr {
				t.Fatalf("error %v, want error %v", err, tt.wantErr)
			}
			if tt.wantErr {
				return
			}
			want := map[string]any{}
			if err := json.Unmarshal([]byte(tt.line), &want); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, want) || !reflect.DeepEqual(keys, tt.keys) {
				t.Fatalf("got %v in order %q, want %v in order %q", got, keys, want, tt.keys)
			}
		})
	}
}

func TestRawCell(t *testing.T) {
	t.Parallel()
	tests := []struct {
		raw  string
		want cell
	}{
		{`null`, cell{isNull: true}},
		{`"true"`, cell{text: "true", kind: kindString}},
		{`"a\nb"`, cell{text: "a\nb", kind: kindString}},
		{`true`, cell{text: "true", kind: kindBool}},
		{`-1.5e3`, cell{text: "-1.5e3", kind: kindNumber}},
		{`{ "b": [1, 2], "a": "<&>" }`, cell{text: `{"b":[1,2],"a":"<&>"}`, kind: kindNested}},
	}
	for _, tt := range tests {
		t.Run(tt.raw, func(t *testing.T) {
			t.Parallel()
			got, err := rawCell([]byte(tt.raw))
			if err != nil || got != tt.want {
				t.Fatalf("rawCell(%s) = %+v, %v; want %+v", tt.raw, got, err, tt.want)
			}
		})
	}
}
