package plan

import (
	"reflect"
	"strings"
	"testing"
)

func TestParseLike(t *testing.T) {
	t.Parallel()
	lit := func(s string) LikeToken { return LikeToken{Lit: s} }
	anyChar := LikeToken{IsAny: true}
	tests := []struct {
		pattern, escape string
		want            LikePattern
	}{
		{"", "", LikePattern{AnchorStart: true, AnchorEnd: true}},
		{"%", "", LikePattern{}},
		{"%%", "", LikePattern{}},
		{"abc", "", LikePattern{Parts: []LikePart{{lit("abc")}}, AnchorStart: true, AnchorEnd: true}},
		{"a%b", "", LikePattern{Parts: []LikePart{{lit("a")}, {lit("b")}}, AnchorStart: true, AnchorEnd: true}},
		{"%a_%", "", LikePattern{Parts: []LikePart{{lit("a"), anyChar}}}},
		{"_é_", "", LikePattern{Parts: []LikePart{{anyChar, lit("é"), anyChar}}, AnchorStart: true, AnchorEnd: true}},
		{`a\%`, "", LikePattern{Parts: []LikePart{{lit(`a\`)}}, AnchorStart: true}},
		{"a!%b!_%", "!", LikePattern{Parts: []LikePart{{lit("a%b_")}}, AnchorStart: true}},
		{"a!!", "!", LikePattern{Parts: []LikePart{{lit("a!")}}, AnchorStart: true, AnchorEnd: true}},
		{"a%%", "%", LikePattern{Parts: []LikePart{{lit("a%")}}, AnchorStart: true, AnchorEnd: true}},
		{"aéb", "é", LikePattern{Parts: []LikePart{{lit("ab")}}, AnchorStart: true, AnchorEnd: true}},
	}
	for _, tt := range tests {
		got, err := ParseLike(tt.pattern, tt.escape)
		if err != nil {
			t.Errorf("%q escape %q: %v", tt.pattern, tt.escape, err)
			continue
		}
		if !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%q escape %q:\n got %+v\nwant %+v", tt.pattern, tt.escape, got, tt.want)
		}
	}
}

func TestParseLike_Errors(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ pattern, escape, want string }{
		{"a!", "!", "ends with its escape character"},
		{"a", "!!", "must be empty or one character"},
	} {
		if _, err := ParseLike(tt.pattern, tt.escape); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%q escape %q: err = %v, want %q", tt.pattern, tt.escape, err, tt.want)
		}
	}
}

func TestKey_LikeLiteralsWithWildcards(t *testing.T) {
	t.Parallel()
	// A prefix that holds % must not read as the substring match it
	// would print as unescaped.
	prefix := Key(Case{Whens: []When{{Cond: HasPrefix("s", "%a"), Then: Const{int64(1)}}}})
	contains := Key(Case{Whens: []When{{Cond: Contains("s", "a"), Then: Const{int64(1)}}}})
	if prefix == contains {
		t.Fatalf("both read %s", prefix)
	}
	if want := `CASE WHEN ("s" LIKE '\%a%' ESCAPE '\') THEN 1 END`; prefix != want {
		t.Errorf("prefix reads %s, want %s", prefix, want)
	}
}
