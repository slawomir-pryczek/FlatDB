//go:build test

package slab

import (
	"FlatDB/gocached/common"
	"fmt"
	"sync/atomic"
)

// Helper for stress tests (go/tests). Compiled only with "-tags test", so it won't get into the server

type SlabStats struct {
	Slabs       int      // allocated slabs, in all classes
	Used        int      // chunks which are holding data, or waiting for GC
	Freed       int      // how many slabs rebalancer removed, since start (in 1MB units)
	Interrupted uint64   // slabs which couldn't be removed, and were made writable again
	Errors      []string // broken slabs
	Stuck       int      // deleted chunks, which GC will free only after original TTL ends
}

// CheckSlabs looks at every chunk, and checks if free list and chunk states are matching
//   - chunk on the free list twice = double free, 2 items would get the same memory
//   - used chunk on the free list = data would be overwritten
//   - free chunk which is not on the free list = memory leak
func CheckSlabs() SlabStats {

	ret := SlabStats{Freed: int(atomic.LoadInt32(&slabs_freed))}
	for _, class := range slab_classes {

		class.mu.RLock()
		slabs := *(class.slabsptr.Load())
		ret.Interrupted += class.stat_rebal_slab_interrupted
		class.mu.RUnlock()

		ret.Slabs += len(slabs)
		for slab_no, s := range slabs {

			fail := func(format string, args ...any) {
				if len(ret.Errors) < 20 {
					ret.Errors = append(ret.Errors, fmt.Sprintf("class %d, slab %d: ", class.slab_class_no, slab_no)+fmt.Sprintf(format, args...))
				}
			}

			s.mu.Lock()
			if len(s.chunks_free_list) != s.chunks_free {
				fail("chunks_free is %d, but free list has %d items", s.chunks_free, len(s.chunks_free_list))
			}

			is_free := make([]bool, s.chunks_count)
			for _, chunk_id := range s.chunks_free_list {
				if is_free[chunk_id] {
					fail("chunk %d is on the free list twice", chunk_id)
				}
				is_free[chunk_id] = true

				state := s.getChunkMemoryPtr(chunk_id)[CHUNK_POS_STATE]
				if state == STATE_CAN_USE || state == STATE_SCHEDULED_FOR_DELETION {
					fail("chunk %d is free, but it's in state %d", chunk_id, state)
				}
			}
			for chunk_id, free := range is_free {
				if free {
					continue
				}
				switch s.getChunkMemoryPtr(uint16(chunk_id))[CHUNK_POS_STATE] {
				case STATE_DELETED:
					fail("chunk %d is deleted, but it's not on the free list", chunk_id)
				case STATE_SCHEDULED_FOR_DELETION:
					if s.elx_expire[chunk_id] > uint32(common.TSNow())+60 {
						ret.Stuck++
					}
				}
			}
			ret.Used += s.chunks_count - s.chunks_free
			s.mu.Unlock()
		}
	}

	return ret
}

// FakeMemoryFull makes the server think that it can't add more slabs, call returned function to bring memory back
func FakeMemoryFull() func() {
	allocated := atomic.SwapInt32(&slabs_allocated, slabs_max)
	restored := false
	return func() {
		if !restored {
			atomic.StoreInt32(&slabs_allocated, allocated)
			restored = true
		}
	}
}

// TestWithSlab returns copy of the item which points to a different slab
func (this *StoredItem) TestWithSlab(slab_no uint16) *StoredItem {
	ret := *this
	ret.slab_no = slab_no
	return &ret
}

// TestCanLockClass checks if lock of item's slab class wasn't leaked
func (this *StoredItem) TestCanLockClass() bool {
	class := getSlabClass(int(this.slab_class_no))
	if !class.mu.TryLock() {
		return false
	}
	class.mu.Unlock()
	return true
}

// TestOpenReader starts reading the item, chunk can't be freed until Release is called
func (this *StoredItem) TestOpenReader() *chunk {
	class := getSlabClass(int(this.slab_class_no))
	slabs := *(class.slabsptr.Load())
	return slabs[this.slab_no].GetChunkForReadC(this.chunk_no, this.CAS)
}

// TestRunGC runs GC for the slab where item is stored, returns number of free chunks
func (this *StoredItem) TestRunGC() int {
	RunGCForSlab(uint16(this.slab_class_no), this.slab_no)

	class := getSlabClass(int(this.slab_class_no))
	slabs := *(class.slabsptr.Load())
	s := slabs[this.slab_no]
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.chunks_free
}

// TestSetCAS sets global CAS counter, next item will get cas+1
func TestSetCAS(cas uint32) {
	atomic.StoreUint32(&cas_global, cas)
}

// TestLockSlab makes the slab which holds this item read only, same as rebalancer does. Returns number of slab class
func (this *StoredItem) TestLockSlab() int {
	__lock_for_read(uint16(this.slab_class_no), this.slab_no, true)
	return int(this.slab_class_no)
}
