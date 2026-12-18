package fsutil

import (
	"os"
	"syscall"
)

// fBarrierFsync is F_BARRIERFSYNC from <sys/fcntl.h>; package syscall does
// not define it.
const fBarrierFsync = 85

// barrier issues F_BARRIERFSYNC: an fsync(2) followed by an I/O barrier,
// without the drive cache flush of F_FULLFSYNC. If the call fails it falls
// back to the full sync.
func barrier(f *os.File) error {
	rc, err := f.SyscallConn()
	if err != nil {
		return f.Sync()
	}
	var errno syscall.Errno
	if err := rc.Control(func(fd uintptr) {
		for {
			_, _, errno = syscall.Syscall(syscall.SYS_FCNTL, fd, fBarrierFsync, 0)
			if errno != syscall.EINTR {
				return
			}
		}
	}); err != nil || errno != 0 {
		return f.Sync()
	}
	return nil
}

// BarrierSpans reports whether a barrier on any of paths orders writes to
// all of them: they are on one device. It reports false if one cannot be
// statted.
func BarrierSpans(paths ...string) bool {
	var dev int32
	for i, p := range paths {
		var st syscall.Stat_t
		if err := syscall.Stat(p, &st); err != nil {
			return false
		}
		if i > 0 && st.Dev != dev {
			return false
		}
		dev = st.Dev
	}
	return true
}
