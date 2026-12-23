//go:build test

package tests

import (
	"FlatDB/gocached/ops"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// Tests of dump files. Every test is using its own working directory, so it won't touch real dumps

// testDumpDir creates a new working directory. Dump directory is created here, because the server can create it without
// "x" permission, then nothing is saved if we're not root (see TestDumpDirPermissions)
func testDumpDir(t *testing.T) {
	t.Helper()
	t.Chdir(t.TempDir())
	if err := os.Mkdir("dump", 0755); err != nil {
		t.Fatal(err)
	}
}

// testReload removes everything from memory, and reads the dump
func testReload() {
	ops.OpFlush(false)
	ops.ReadFromFiles()
}

// Key is touched when the dump is running. It has to be in the dump
func TestDumpTouch(t *testing.T) {

	if newInstance(t) {
		return
	}
	testDumpDir(t)

	for _, key := range []string{"plain", "touched"} {
		if !ops.OpSetKey(key, []byte("value"), testExp()) {
			t.Fatal("cannot store")
		}
	}

	done := make(chan bool)
	go func() {
		ops.StoreToFiles()
		done <- true
	}()
	time.Sleep(50 * time.Millisecond) // dump waits 100ms before it starts reading the hashmaps
	if !ops.OpTouch("touched", testExp(), nil) {
		t.Fatal("cannot touch")
	}
	<-done

	testReload()
	for _, key := range []string{"plain", "touched"} {
		if v := testGet(key); v != "value" {
			t.Errorf("KEY LOST: %s, expected \"value\", got %q", key, v)
		}
	}
}

// Previous dump had more files (server with more shards), so some of them are not overwritten by the new one.
// Old files can't replace new data
func TestDumpLeftoverFiles(t *testing.T) {

	if newInstance(t) {
		return
	}
	testDumpDir(t)

	const key = "key"
	ops.OpSetKey(key, []byte("stale"), testExp())
	ops.StoreToFiles()

	// take the file which has our key, and save it as the last one
	source, count := "", 0
	for ; ; count++ {
		path := fmt.Sprintf("dump/fdata.%d.dump", count)
		info, err := os.Stat(path)
		if err != nil {
			break
		}
		if info.Size() > 0 {
			source = path
		}
	}
	data, err := os.ReadFile(source)
	if err != nil {
		t.Fatal("no data in dump files: ", err)
	}
	if err := os.WriteFile(fmt.Sprintf("dump/fdata.%d.dump", count), data, 0644); err != nil {
		t.Fatal(err)
	}

	ops.OpSetKey(key, []byte("fresh"), testExp())
	ops.StoreToFiles()

	testReload()
	if v := testGet(key); v != "fresh" {
		t.Errorf("OLD DUMP FILE WAS USED: expected \"fresh\", got %q", v)
	}
}

const env_dump_phase = "FLATDB_TEST_DUMP_PHASE"
const dump_crash_keys = 20000

// Server is restarted, and then it's killed in the middle of next dump. Every key needs to be there after another
// restart, old or new value is fine.
//
// It's important that the key always goes to the same shard (so to the same file), also in a new process. Otherwise
// files from 2 dumps can't be mixed: key can be missing in both of them
func TestStressDumpCrash(t *testing.T) {

	switch os.Getenv(env_dump_phase) {
	case "save":
		dumpCrashSet(t, "v1")
		start := time.Now()
		ops.StoreToFiles()
		took := strconv.FormatInt(time.Since(start).Milliseconds(), 10)
		if err := os.WriteFile("took", []byte(took), 0644); err != nil {
			t.Fatal(err)
		}
		return

	case "crash":
		dumpCrashSet(t, "v2")
		_took, _ := os.ReadFile("took")
		took, err := strconv.Atoi(string(_took))
		if err != nil {
			t.Fatal(err)
		}
		go ops.StoreToFiles()

		// files are written one by one, and then the dump is waiting 1s. Stop when around half of files is ready
		time.Sleep(time.Duration(max(took-1000, 0)/2) * time.Millisecond)
		os.Exit(0)

	case "check":
		v1, v2, lost := 0, 0, 0
		for i := 0; i < dump_crash_keys; i++ {
			switch testGet(fmt.Sprintf("key:%d", i)) {
			case "v1":
				v1++
			case "v2":
				v2++
			default:
				lost++
			}
		}
		t.Logf("old value: %d, new value: %d, lost: %d", v1, v2, lost)
		if lost > 0 {
			t.Errorf("KEYS LOST: %d of %d", lost, dump_crash_keys)
		}
		return
	}

	if testing.Short() {
		t.Skip("needs 2 full dumps")
	}

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "dump"), 0755); err != nil {
		t.Fatal(err)
	}

	// server reads the dump when it's starting, so just run it in the same directory
	for _, phase := range []string{"save", "crash", "check"} {
		cmd := exec.Command(exe, "-test.run=^TestStressDumpCrash$", "-test.v", "-test.timeout=2m")
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), env_dump_phase+"="+phase)
		if out, err := cmd.CombinedOutput(); err != nil {
			if len(out) > 2000 {
				out = out[len(out)-2000:]
			}
			t.Fatalf("%s\nFAILED in phase %q: %v", out, phase, err)
		}
	}
}

func dumpCrashSet(t *testing.T, value string) {
	t.Helper()
	for i := 0; i < dump_crash_keys; i++ {
		if !ops.OpSetKey(fmt.Sprintf("key:%d", i), []byte(value), testExp()) {
			t.Fatal("cannot store")
		}
	}
}
