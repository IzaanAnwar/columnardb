package columnardb

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

// TestLayering keeps the query packages' dependencies pointing down: a
// plan knows nothing of how it was written or how it runs, the parser
// only produces plans, and the executor runs plans without the parser.
func TestLayering(t *testing.T) {
	t.Parallel()
	const mod = "github.com/IzaanAnwar/columnardb/"
	rules := []struct {
		pkg   string
		allow []string // nil allows any of the module's packages
		deny  []string
	}{
		{pkg: "internal/plan", allow: []string{}},
		{pkg: "internal/sql", allow: []string{"internal/plan"}},
		{pkg: "internal/exec", deny: []string{"internal/sql"}},
	}
	for _, r := range rules {
		allowed := "the standard library"
		if len(r.allow) > 0 {
			allowed += " and " + strings.Join(r.allow, ", ")
		}
		out, err := exec.Command("go", "list", "-deps", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", "./"+r.pkg).Output()
		if err != nil {
			t.Fatalf("go list %s: %v", r.pkg, err)
		}
		for dep := range strings.FieldsSeq(string(out)) {
			dep = strings.TrimPrefix(dep, mod)
			switch {
			case dep == r.pkg:
			case r.allow != nil && !slices.Contains(r.allow, dep):
				t.Errorf("%s depends on %s; it may depend only on %s", r.pkg, dep, allowed)
			case slices.Contains(r.deny, dep):
				t.Errorf("%s must not depend on %s", r.pkg, dep)
			}
		}
	}
}
