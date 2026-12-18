package fsutil

import (
	"fmt"
	"os"
	"syscall"
)

// fBarrierFsync is F_BARRIERFSYNC from <sys/fcntl.h>; package syscall does
// not define it.
const fBarrierFsync = 85

// barrier issues F_BARRIERFSYNC on APFS: an fsync(2) followed by an I/O
// barrier, without the drive cache flush of F_FULLFSYNC. Anywhere else, or
// if the call fails, it is a full sync: HFS can drop a failed barrier and
// still report success.
func barrier(f *os.File) error {
	if typ, err := FSType(f); err != nil || typ != "apfs" {
		return Full(f)
	}
	var errno syscall.Errno
	if err := withFd(f, func(fd int) error {
		for {
			_, _, errno = syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), fBarrierFsync, 0)
			if errno != syscall.EINTR {
				return nil
			}
		}
	}); err != nil || errno != 0 {
		return Full(f)
	}
	return nil
}

// FSType and Device report the file system type and the device of an open
// file; tests swap them.
var (
	FSType = fsType
	Device = device
)

func fsType(f *os.File) (string, error) {
	var st syscall.Statfs_t
	if err := withFd(f, func(fd int) error { return syscall.Fstatfs(fd, &st) }); err != nil {
		return "", err
	}
	var b []byte
	for _, c := range st.Fstypename {
		if c == 0 {
			break
		}
		b = append(b, byte(c))
	}
	return string(b), nil
}

func device(f *os.File) (int32, error) {
	var st syscall.Stat_t
	if err := withFd(f, func(fd int) error { return syscall.Fstat(fd, &st) }); err != nil {
		return 0, err
	}
	return st.Dev, nil
}

func withFd(f *os.File, fn func(fd int) error) error {
	rc, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var ferr error
	if err := rc.Control(func(fd uintptr) { ferr = fn(int(fd)) }); err != nil {
		return err
	}
	return ferr
}

// SyncOtherDevices fully syncs each of dirs that is not on root's device,
// which also makes the writes barriers ordered there durable: a barrier
// orders writes on its own device only.
func SyncOtherDevices(root string, dirs ...string) error {
	r, err := os.Open(root)
	if err != nil {
		return fmt.Errorf("open dir for sync: %w", err)
	}
	rootDev, rootErr := Device(r)
	_ = r.Close()
	for _, dir := range dirs {
		d, err := os.Open(dir)
		if err != nil {
			return fmt.Errorf("open dir for sync: %w", err)
		}
		dev, err := Device(d)
		if err != nil || rootErr != nil || dev != rootDev {
			err = Full(d)
		}
		_ = d.Close()
		if err != nil && !isUnsupported(err) {
			return fmt.Errorf("sync dir: %w", err)
		}
	}
	return nil
}
