package columnardb

import (
	"github.com/IzaanAnwar/columnardb/internal/engine"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/fsutil"
	"github.com/IzaanAnwar/columnardb/internal/manifest"
	"github.com/IzaanAnwar/columnardb/internal/plan"
)

var (
	// ErrUnknownColumn means a name matches no column of the schema.
	ErrUnknownColumn = plan.ErrUnknownColumn
	// ErrClosed means the DB was closed.
	ErrClosed = engine.ErrClosed
	// ErrReadOnly means a write was attempted on a read-only handle.
	ErrReadOnly = engine.ErrReadOnly
	// ErrLocked means another process has the datastore open for writing.
	ErrLocked = fsutil.ErrLocked
	// ErrExists means Create found a datastore already there.
	ErrExists = engine.ErrExists
	// ErrNotFound means Open found no datastore.
	ErrNotFound = engine.ErrNotFound
	// ErrCorrupt means stored data failed a checksum or structural check.
	ErrCorrupt = format.ErrCorrupt
	// ErrBroken means the datastore handle can no longer write; reopen it.
	// A write it failed may or may not have reached the disk, and the
	// reopened datastore holds it if it did.
	ErrBroken = engine.ErrBroken
	// ErrUnsupportedFormat means the datastore is in a format this release
	// does not know, such as one a newer release wrote.
	ErrUnsupportedFormat = manifest.ErrUnsupportedFormat
)
