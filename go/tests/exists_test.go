package tests

import (
	"FlatDB/gocached/common"
	"FlatDB/gocached/ops"
	"testing"
	"time"
)

// Missing key can't panic, or leave the shard locked
func TestExistsMissingKey(t *testing.T) {

	if newInstance(t) {
		return
	}

	const key = "no-such-key"
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("PANIC: %v", r)
			}
		}()
		if ops.OpExists(key) {
			t.Error("key shouldn't exist")
		}
	}()

	done := make(chan bool, 1)
	go func() { done <- ops.OpSetKey(key, []byte("1"), uint32(common.TSNow()+60)) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("shard lock was LEAKED")
	}
	if !ops.OpExists(key) {
		t.Error("key should exist")
	}
}
