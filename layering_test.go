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
// Storage knows nothing of queries.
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
		{pkg: "internal/engine", deny: []string{"internal/plan", "internal/sql", "internal/exec"}},
	}
	for _, r := range rules {
		allowed := "the standard library"
		if len(r.allow) > 0 {
			allowed += " and " + strings.Join(r.allow, ", ")
		}
		// -test holds the package's tests to the same rule.
		cmd := exec.Command("go", "list", "-deps", "-test", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", "./"+r.pkg)
		out, err := cmd.Output()
		if err != nil {
			var stderr []byte
			if ee, ok := err.(*exec.ExitError); ok {
				stderr = ee.Stderr
			}
			t.Fatalf("go list %s: %v\n%s", r.pkg, err, stderr)
		}
		for line := range strings.Lines(string(out)) {
			dep, _, _ := strings.Cut(strings.TrimSpace(line), " ")
			dep = strings.TrimSuffix(strings.TrimPrefix(dep, mod), ".test")
			if dep == "" {
				continue
			}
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
