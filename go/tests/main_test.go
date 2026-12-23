package tests

// Tests of the whole storage engine (hashmap + slab + GC + rebalancer)
//
//	go test -tags test -short ./tests   - fast tests
//	go test -tags test -v ./tests       - all tests, takes about 1.5 minute
//
// Every test is running in a separate process, so it always has a new, empty FlatDB instance
// Access to internals is in test_hooks.go, in gocached/ops and gocached/slab

import (
	"FlatDB/tests/testenv"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

const env_instance = "FLATDB_TEST_INSTANCE"

func init() {
	os.Args = testenv.Args // config is loaded, bring back test flags
}

// newInstance runs the test in a new process. Use it at the beginning of every test:
//
//	if newInstance(t) {
//		return
//	}
//
// Returns false in the new process, so the test can continue there. For debugging set FLATDB_TEST_INSTANCE to
// name of the test, then it'll run without starting another process, so breakpoints will work
func newInstance(t *testing.T) bool {

	t.Helper()
	if os.Getenv(env_instance) == t.Name() {
		return false
	}

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	// stop the process before go test timeout, so it won't be left running
	ctx := context.Background()
	if deadline, exists := t.Deadline(); exists {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline.Add(-5*time.Second))
		defer cancel()
	}

	cmd := exec.CommandContext(ctx, exe, "-test.run=^"+t.Name()+"$", "-test.v", "-test.timeout=0")
	cmd.Env = append(os.Environ(), env_instance+"="+t.Name())
	out, err := cmd.CombinedOutput()

	if err != nil {
		var testLines []string
		for _, line := range strings.Split(string(out), "\n") {
			trimmed := strings.TrimSpace(line)
			if file, rest, ok := strings.Cut(trimmed, ":"); ok && strings.HasSuffix(file, "_test.go") {
				testLines = append(testLines, trimmed)
				if os.Getenv("GITHUB_ACTIONS") == "true" {
					if lineNo, msg, ok := strings.Cut(rest, ":"); ok {
						fmt.Printf("::error file=go/tests/%s,line=%s::%s: %s\n",
							file, lineNo, t.Name(), strings.TrimSpace(msg))
					}
				}
			}
		}
		if len(testLines) > 0 {
			t.Fatalf("%s\nFAILED (%s): %v\n%s",
				out, t.Name(), err, strings.Join(testLines, "\n"))
		}
		t.Fatalf("%s\nFAILED (%s): %v", out, t.Name(), err)
	}

	// test passed, so show only its own messages, without server output
	if testing.Verbose() {
		for _, line := range strings.Split(string(out), "\n") {
			if strings.Contains(line, "_test.go:") {
				fmt.Println(line)
			}
		}
	}
	return true
}
