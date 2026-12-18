//go:build test

package tests

import (
	"FlatDB/gocached/common"
	"FlatDB/gocached/slab"
	"testing"
	"time"
)

// Tests for StoredItem.Increment and Delete - slab only, without hashmap. These are cases which are hard to get using normal
// operations: no memory, slab removed by the rebalancer, chunk which is being read.
//
// Increment under load (with hashmap, GC and rebalancer running) is tested in stress_increment_test.go
// Rebalancer and GC are tested in stress_rebalance_gc_test.go

func testExp() uint32 { return uint32(common.TSNow()) + 3600 }

// Store fails (no free chunks, no new slabs allowed) while the counter needs a new chunk.
// The increment has to fail, but the old value must survive.
func TestIncrementStoreFails(t *testing.T) {

	if newInstance(t) {
		return
	}

	item := slab.Store([]byte("99999999"), testExp()) // 8 digits, +1 moves it to the next slab class
	if item == nil {
		t.Fatal("cannot store")
	}

	restore_memory := slab.FakeMemoryFull()
	defer restore_memory()

	fillers := []*slab.StoredItem{}
	for {
		f := slab.Store([]byte("123456789"), testExp())
		if f == nil {
			break
		}
		fillers = append(fillers, f)
	}

	if updated, val := item.Increment(1, testExp()); updated != nil || val != nil {
		t.Fatalf("increment should fail, got %q", val)
	}
	if v := string(item.Get()); v != "99999999" {
		t.Fatalf("COUNTER LOST: expected 99999999, got %q", v)
	}

	// in-place update needs no memory, so it still has to work
	if updated, val := item.Increment(-1, testExp()); updated == nil || string(val) != "99999998" {
		t.Fatalf("in-place update failed, got %q", val)
	}

	// memory is available again
	restore_memory()
	updated, val := item.Increment(2, testExp())
	if updated == nil || string(val) != "100000000" || string(updated.Get()) != "100000000" {
		t.Fatalf("increment after freeing memory failed, got %q", val)
	}
	if item.Exists() {
		t.Fatal("old chunk was not deleted")
	}

	updated.Delete()
	for _, f := range fillers {
		f.Delete()
	}
}

// Hashmap points to a slab that was already removed by the rebalancer
func TestIncrementRemovedSlab(t *testing.T) {

	if newInstance(t) {
		return
	}

	item := slab.Store([]byte("5"), testExp())
	stale := item.TestWithSlab(0xffff)

	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("PANIC: %v", r)
			}
		}()
		if updated, val := stale.Increment(1, testExp()); updated != nil || val != nil {
			t.Errorf("expected nil, got %q", val)
		}
	}()

	locked := false
	for i := 0; i < 100 && !locked; i++ { // GC can hold this lock for a moment
		if locked = item.TestCanLockClass(); !locked {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if !locked {
		t.Fatal("slab class lock was LEAKED")
	}
	item.Delete()
}

// Chunk is being read: the reader must keep the old value, new value goes to a new chunk
func TestIncrementWhileReading(t *testing.T) {

	if newInstance(t) {
		return
	}

	item := slab.Store([]byte("5"), testExp())
	reader := item.TestOpenReader()
	if reader == nil {
		t.Fatal("cannot read")
	}

	updated, val := item.Increment(1, testExp())
	if updated == nil || string(val) != "6" || string(updated.Get()) != "6" {
		t.Fatalf("expected 6, got %q", val)
	}
	if v := string(reader.ReadValue()); v != "5" {
		t.Fatalf("value changed under the reader: %q", v)
	}
	reader.Release()
	if item.Exists() {
		t.Fatal("old chunk still exists")
	}
	updated.Delete()
}

// Item is deleted while it's being read, so chunk can't be freed at once. It should be freed by GC when the read ends,
// not after the original TTL.
//
// It can happen even if hash map is locked for reading: stale entry of other key can point to this chunk. Then for
// a moment the chunk is read-locked, before we see that CAS is different.
func TestDeleteWhileReading(t *testing.T) {

	if newInstance(t) {
		return
	}

	item := slab.Store([]byte("5"), testExp())
	reader := item.TestOpenReader()
	if reader == nil {
		t.Fatal("cannot read")
	}

	free := item.TestRunGC()

	item.Delete()
	if item.Exists() {
		t.Fatal("item still exists")
	}
	if v := string(reader.ReadValue()); v != "5" {
		t.Fatalf("value changed under the reader: %q", v)
	}
	reader.Release()

	for i := 0; i < 50; i++ {
		if item.TestRunGC() > free {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("CHUNK LEAKED: deleted item is still using memory after 5s, it'll be freed when its TTL ends")
}
