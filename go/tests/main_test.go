package tests

// Tests of the whole storage engine (hashmap + slab + GC + rebalancer)
//
//	go test -tags test -short ./tests   - fast tests
//	go test -tags test -v ./tests       - all tests, takes about 1.5 minute
//
// Access to internals is in test_hooks.go, in gocached/ops and gocached/slab

import (
	"FlatDB/tests/testenv"
	"os"
)

func init() {
	os.Args = testenv.Args // config is loaded, bring back test flags
}
