//go:build test

package tests

import (
	"FlatDB/gocached/ops"
	"FlatDB/gocached/slab"
	"strings"
	"testing"
)

// Operations which can lose data while the server is running: CAS wraparound and no memory.
// Dump files are tested in dump_test.go

func testGet(key string) string {
	return string(ops.OpGetKey(key, func(n int) []byte { return make([]byte, n) }))
}

// CAS is uint32, so on a busy server it'll go back to 0. When the same key is in current and old hashmap we need to
// take the newer one, also when the newer one has lower CAS
func TestCASWraparound(t *testing.T) {

	if newInstance(t) {
		return
	}

	tests := []struct {
		name             string
		cas_old, cas_new uint32
	}{
		{"no wraparound", 1000, 2000},
		{"over the sign bit", 0x7ffffff0, 0x80000010},
		{"wraparound", 0xfffffff0, 0x10},
	}
	for _, test := range tests {
		key := "cas " + test.name

		slab.TestSetCAS(test.cas_old)
		if !ops.OpSetKey(key, []byte("old"), testExp()) {
			t.Fatal("cannot store")
		}
		ops.RunHashGC(0) // moves the key to old hashmap
		if v := testGet(key); v != "old" {
			t.Errorf("%s: key is only in old hashmap, expected \"old\", got %q", test.name, v)
		}

		slab.TestSetCAS(test.cas_new)
		if !ops.OpSetKey(key, []byte("new"), testExp()) {
			t.Fatal("cannot store")
		}
		if v := testGet(key); v != "new" {
			t.Errorf("%s: KEY LOST: set returned true, expected \"new\", got %q", test.name, v)
		}
	}
}

// There's no memory for the new value. The operation has to fail, but the old value must survive (same as for increment,
// see TestIncrementStoreFails)
func TestOverwriteStoreFails(t *testing.T) {

	if newInstance(t) {
		return
	}

	operations := []struct {
		name string
		run  func(key string, data []byte, expires uint32) bool
	}{
		{"set", ops.OpSetKey},
		{"replace", ops.OpReplaceKey},
		{"replicator set", ops.OpSetRawForReplicator},
	}

	for _, op := range operations {
		if !ops.OpSetKey(op.name, []byte("old"), testExp()) {
			t.Fatal("cannot store")
		}
	}

	restore_memory := slab.FakeMemoryFull()
	defer restore_memory()

	// large item needs other slab class, which has no slabs yet
	large := []byte(strings.Repeat("x", 5000))
	for _, op := range operations {
		if op.run(op.name, large, testExp()) {
			t.Fatalf("%s: should fail, there's no memory", op.name)
		}
		if v := testGet(op.name); v != "old" {
			t.Errorf("%s: OLD VALUE LOST: expected \"old\", got %q", op.name, v)
		}
	}

	// memory is available again
	restore_memory()
	for _, op := range operations {
		if !op.run(op.name, large, testExp()) || testGet(op.name) != string(large) {
			t.Errorf("%s: failed after freeing memory", op.name)
		}
	}
}

// Rebalancer is moving items out of a slab, but there's no room in other slabs. Items need to stay where they are
func TestMoveStoreFails(t *testing.T) {

	if newInstance(t) {
		return
	}

	const key = "key"
	if !ops.OpSetKey(key, []byte("value"), testExp()) {
		t.Fatal("cannot store")
	}

	restore_memory := slab.FakeMemoryFull()
	defer restore_memory()

	moved, _, failed := ops.TestMoveKey(key)
	if moved != 0 || failed != 1 {
		t.Fatalf("move should fail, got moved: %d, failed: %d", moved, failed)
	}
	if v := testGet(key); v != "value" {
		t.Fatalf("ITEM LOST: expected \"value\", got %q", v)
	}

	// memory is available again
	restore_memory()
	if moved, _, _ := ops.TestMoveKey(key); moved != 1 {
		t.Error("item wasn't moved after freeing memory")
	}
	if v := testGet(key); v != "value" {
		t.Errorf("ITEM LOST after move: got %q", v)
	}
}
