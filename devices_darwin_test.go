package columnardb

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/fsutil"
)

// segments/ moving to another device after Open must still be fully
// synced before the manifest names its files. macOS has no tmpfs to move
// it to, so the device is faked.
func TestCommit_ChecksDevicesAtEachCommit(t *testing.T) {
	db, err := Create(t.TempDir(), tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	old := fsutil.Device
	t.Cleanup(func() { fsutil.Device = old })
	fsutil.Device = func(f *os.File) (int32, error) {
		d, err := old(f)
		if filepath.Base(f.Name()) == segmentsDir {
			d++
		}
		return d, err
	}
	if err := db.InsertRow(int64(1), "x"); err != nil {
		t.Fatal(err)
	}
	// segments/, then the manifest's directory
	if full, barriers := countSyncs(t, db.Flush); full != 2 || barriers != 4 {
		t.Fatalf("flush: %d full syncs and %d barriers, want 2 and 4", full, barriers)
	}
}
