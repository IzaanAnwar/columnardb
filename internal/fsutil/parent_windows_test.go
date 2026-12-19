//go:build windows

package fsutil

import (
	"path/filepath"
	"testing"
)

func TestParentDir_KeepsExtendedPrefixes(t *testing.T) {
	t.Parallel()
	abs := func(p string) string {
		a, err := filepath.Abs(p)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	tests := []struct{ in, want string }{
		{in: ".", want: filepath.Dir(abs("."))},
		{in: "..", want: filepath.Dir(abs(".."))},
		{in: `C:\Temp\db`, want: `C:\Temp`},
		{in: `\\?\C:\Temp\db`, want: `\\?\C:\Temp`},
		{in: `\\?\UNC\server\share\db`, want: `\\?\UNC\server\share`},
		{in: `\\server\share\dir\db`, want: `\\server\share\dir`},
	}
	for _, tt := range tests {
		if got := parentDir(tt.in); got != tt.want {
			t.Errorf("parentDir(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}
