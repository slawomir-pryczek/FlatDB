//go:build test && linux

package tests

import (
	"FlatDB/gocached/ops"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"testing"
)

// Writing the dump fails (like when the disk is full). Previous, good dump can't be replaced with a broken one
func TestDumpWriteFails(t *testing.T) {

	if newInstance(t) {
		return
	}
	testDumpDir(t)

	const key = "key"
	old_value := strings.Repeat("a", 100000)
	new_value := strings.Repeat("b", 100000)

	ops.OpSetKey(key, []byte(old_value), testExp())
	ops.StoreToFiles()
	testReload()
	if testGet(key) != old_value {
		t.Fatal("first dump is not correct")
	}

	// limit file size to 10kB, so writes will return an error
	signal.Ignore(syscall.SIGXFSZ)
	limit := syscall.Rlimit{}
	if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &limit); err != nil {
		t.Fatal(err)
	}
	small := limit
	small.Cur = 10000
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &small); err != nil {
		t.Fatal(err)
	}

	ops.OpSetKey(key, []byte(new_value), testExp())
	ops.StoreToFiles()
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limit); err != nil {
		t.Fatal(err)
	}

	testReload()
	if v := testGet(key); v != old_value {
		t.Errorf("GOOD DUMP WAS LOST: expected %d bytes from previous dump, got %d bytes", len(old_value), len(v))
	}
}

// Server creates the dump directory. Without "x" permission only root can save files there. We're checking the
// permissions, so the test works for root too
func TestDumpDirPermissions(t *testing.T) {

	if newInstance(t) {
		return
	}
	t.Chdir(t.TempDir())

	ops.StoreToFiles()
	info, err := os.Stat("dump")
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm&0700 != 0700 {
		t.Errorf("dump directory has permissions %o, owner needs rwx", perm)
	}
}
