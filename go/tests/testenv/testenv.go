// Package testenv provides config for tests, import it as _ "FlatDB/tests/testenv"
//
// FlatDB packages are reading conf.json in init(), and the loader looks for it next to the executable (Linux) or takes
// the path from first command line parameter (Windows). When running tests the executable is in a temporary directory
// and first parameter is a test flag, so we need to prepare both before the loader starts.
//
// It works because packages are initialized in order of import path (Go 1.21+), and this one has no dependencies
// other than standard library. So don't import any FlatDB or HSServer packages here!
package testenv

import (
	"os"
	"path/filepath"
)

const config = `{
"REBALANCE":"15-50,40-80,50-80,50-80",
"REBALANCE_TIME":"300"
}`

// Args are original command line parameters
var Args = os.Args

func init() {

	exe, err := os.Executable()
	if err != nil {
		panic(err)
	}

	path := filepath.Join(filepath.Dir(exe), "conf.json")
	if _, err := os.Stat(path); os.IsNotExist(err) {
		if err := os.WriteFile(path, []byte(config), 0644); err != nil {
			panic(err)
		}
	}
	os.Args = []string{Args[0], path}
}
