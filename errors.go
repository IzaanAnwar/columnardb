package columnardb

import (
	"errors"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/fsutil"
	"github.com/IzaanAnwar/columnardb/internal/manifest"
	"github.com/IzaanAnwar/columnardb/internal/plan"
)

var (
	// ErrUnknownColumn means a name matches no column of the schema.
	ErrUnknownColumn = plan.ErrUnknownColumn
	// ErrClosed means the DB was closed.
	ErrClosed = errors.New("columnardb: closed")
	// ErrReadOnly means a write was attempted on a read-only handle.
	ErrReadOnly = errors.New("columnardb: read-only")
	// ErrLocked means another process has the datastore open for writing.
	ErrLocked = fsutil.ErrLocked
	// ErrExists means Create found a datastore already there.
	ErrExists = errors.New("columnardb: datastore already exists")
	// ErrNotFound means Open found no datastore.
	ErrNotFound = errors.New("columnardb: no datastore")
	// ErrCorrupt means stored data failed a checksum or structural check.
	ErrCorrupt = format.ErrCorrupt
	// ErrBroken means the datastore handle can no longer write; reopen it.
	// A write it failed may or may not have reached the disk, and the
	// reopened datastore holds it if it did.
	ErrBroken = errors.New("columnardb: the datastore handle can no longer write; reopen it")
	// ErrUnsupportedFormat means the datastore is in a format this release
	// does not know, such as one a newer release wrote.
	ErrUnsupportedFormat = manifest.ErrUnsupportedFormat
)
