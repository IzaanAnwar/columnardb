package columnardb

import (
	"errors"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/fsutil"
)

var (
	// ErrUnknownColumn means a name matches no column of the schema.
	ErrUnknownColumn = errors.New("columnardb: unknown column")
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
)
