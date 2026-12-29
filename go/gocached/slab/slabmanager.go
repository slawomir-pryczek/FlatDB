package slab

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

type slab_class struct {
	slab_class_no uint8

	slab_chunk_size      int
	slab_chunk_count     int
	slab_margin          int
	slab_size_multiplier int

	slabsptr atomic.Pointer[[]*slab]

	mu             sync.RWMutex
	_lastfree_slab int

	stat_store_failed           int
	stat_slab_freed             int
	stat_rebal_slabs_rebalanced int
	stat_rebal_gc_needed        int

	stat_rebal_took_us       uint64
	stat_rebal_slabs_scanned uint64

	stat_rebal_item_moved       uint64
	stat_rebal_item_failed      uint64
	stat_rebal_slab_interrupted uint64
}

type StoredItem struct {
	slab_class_no uint8
	slab_no       uint16
	chunk_no      uint16

	CAS, Expires uint32
}

const conf_min_chunk_size = 26
const conf_slab_size = 1024 * 1024
const conf_slab_hi = 4
const conf_slab_hi_multiplier = 6

const factor = 0.11
const slabs_max = 9000

var slabs_allocated = int32(0)
var slabs_freed = int32(0)
var slab_classes []*slab_class

// Slab size fast lookup
const ss_lookup_table_size = 4096

var ss_lookup_table [ss_lookup_table_size]int8
var ss_chunk_sizes []int

func init() {

	slab_classes = make([]*slab_class, 0)

	i := 0
	max_slab_size := conf_slab_size
	size_multiplier := 1
	for size := float64(conf_min_chunk_size); int(size) < max_slab_size; {

		if i >= conf_slab_hi {
			max_slab_size = conf_slab_size * conf_slab_hi_multiplier
			size_multiplier = conf_slab_hi_multiplier
		}

		_size := int(size)
		_chunks := max_slab_size / _size
		if int(_chunks) > 0xffff {
			fmt.Printf(" !Too many chunks per slab, maximum is uint16: %d/%d\n", _chunks, 0xffff)
			_chunks = 0xffff
		}

		size_adjusted := max_slab_size / _chunks
		margin := max_slab_size - (size_adjusted * _chunks)

		fmt.Printf("Slab class #%d, %d chunks, chunk size=%db (margin %db) [x%d]\n", i, _chunks, size_adjusted, margin, size_multiplier)

		if int(_chunks) == 0 {
			continue
		}

		tmp := slab_class{}
		tmp.slab_class_no = uint8(i)
		tmp.slab_chunk_size = size_adjusted
		tmp.slab_chunk_count = _chunks
		tmp.slab_margin = margin
		tmp.slab_size_multiplier = size_multiplier

		_sl := make([]*slab, 0)
		tmp.slabsptr.Store(&_sl)
		slab_classes = append(slab_classes, &tmp)

		size += (factor + 1) * size
		i++
	}

	// slab sizes fast lookup
	ss_chunk_sizes = make([]int, len(slab_classes))
	for i, c := range slab_classes {
		ss_chunk_sizes[i] = c.slab_chunk_size
	}
	for s := 0; s < ss_lookup_table_size; s++ {
		ss_lookup_table[s] = -1
		for slab_class, slab_size := range ss_chunk_sizes {
			if s < slab_size {
				ss_lookup_table[s] = int8(slab_class)
				break
			}
		}
	}

	// automatic cleanup function!
	go func() {
		time.Sleep(1 * time.Second)
		for {
			elxRun()
		}
	}()

}

func getSlabClass(slab_class_no int) *slab_class {

	if slab_class_no < 0 || slab_class_no > 0xff || slab_class_no > len(slab_classes) {
		panic("Slab overflow")
	}

	return slab_classes[uint8(slab_class_no)]
}

func getSlabClassFromSize(size_data int) *slab_class {

	requested_chunk_size := CalculateChunkSizeI(size_data)

	if requested_chunk_size < ss_lookup_table_size {
		idx := ss_lookup_table[requested_chunk_size]
		if idx < 0 {
			return nil
		}
		return slab_classes[idx]
	}

	slab_class_no := -1
	large_chunk_start := int(ss_lookup_table[len(ss_lookup_table)-1])
	if large_chunk_start < 0 {
		return nil // all allowed sizes are inside the lookup table
	}
	for i := large_chunk_start; i < len(ss_chunk_sizes); i++ {
		if requested_chunk_size < ss_chunk_sizes[i] {
			slab_class_no = i
			break
		}
	}

	if slab_class_no == -1 {
		return nil
	}
	return getSlabClass(slab_class_no)
}

func (this *slab_class) onSlabChanged() {

}

// add slab this function is not safe, you need to acquire lock to call it.
// Returns new slab plus new slab number
func (this *slab_class) _addSlabUnsafe() (*slab, int) {

	// we cannot allocate any more
	if atomic.LoadInt32(&slabs_allocated) >= slabs_max {
		return nil, -1
	}
	atomic.AddInt32(&slabs_allocated, int32(this.slab_size_multiplier))

	mem_size := (this.slab_chunk_size * this.slab_chunk_count) + this.slab_margin
	tmp := makeSlab(this.slab_chunk_size, this.slab_chunk_count, make([]byte, mem_size))

	slabs_old := *(this.slabsptr.Load())
	slabs := make([]*slab, len(slabs_old), len(slabs_old)+1)
	copy(slabs, slabs_old)
	slabs = append(slabs, tmp)
	this.slabsptr.Store(&slabs)

	return tmp, len(slabs) - 1
}

var xxxx = 0

func Store(data []byte, expires uint32) *StoredItem {

	xxxx++

	slab_class := getSlabClassFromSize(len(data))
	if slab_class == nil {
		fmt.Println("Item too large: ", len(data), "\n")
		if len(data) > 200 {
			fmt.Println("Item too large: ", data[:200], "\n")
		}
		return nil
	}

	shuffle := slab_class._lastfree_slab
	slab_no := -1
	chunk_no := -1
	cas := uint32(0)

	// Add item in already allocated slab(s), this operation won't write to slab list
	// and won't require slab class locking as we get slab list snapshot
	slabs := *(slab_class.slabsptr.Load())
	_len := len(slabs)
	if _len > 2 {
		_rnd_slab := int(cas_global+expires) % len(slabs)
		if slabs[_rnd_slab].chunks_free > 0 {

			if ok, _chunk_no, _cas := slabs[_rnd_slab].Store(expires, data); ok {
				slab_no = _rnd_slab
				chunk_no = int(_chunk_no)
				cas = _cas
				return &StoredItem{slab_class.slab_class_no, uint16(slab_no), uint16(chunk_no), cas, expires}
			}
		}
	}

	for i := 0; chunk_no == -1 && i < _len; i++ {

		// don't lock SLAB, operations are thread safe, so we're doing double-check!
		// TODO: Can be unsafe!
		pos := (i + shuffle) % _len
		if slabs[pos].chunks_free == 0 {
			continue
		}

		if ok, _chunk_no, _cas := slabs[pos].Store(expires, data); ok {
			slab_no = pos
			chunk_no = int(_chunk_no)
			cas = _cas

			if xxxx%10000 == 0 {
				fmt.Print("c", i)
			}
		}
	}

	// We can't store as there are no free slabs left. Let's try to allocate.
	// 1. Do a write lock so only one thread will be allocating at once
	// 2. Re-check the last slab to be sure there's no space as some other thread might have allocated already!
	if chunk_no == -1 {
		if xxxx%10000 == 0 {
			fmt.Print("x")
		}

		slab_class.mu.Lock()

		// Reload and re-test the last slab
		slabs := *(slab_class.slabsptr.Load())
		if len(slabs) > 0 {
			slab_last_no := len(slabs) - 1
			slab_last := slabs[slab_last_no]
			if ok, _chunk_no, _cas := slab_last.Store(expires, data); ok {
				slab_no = slab_last_no
				chunk_no = int(_chunk_no)
				cas = _cas
			}
		}

		if chunk_no == -1 {
			_slab, _slab_no := slab_class._addSlabUnsafe()
			if _slab != nil {
				if ok, _chunk_no, _cas := _slab.Store(expires, data); ok {
					slab_no = _slab_no
					chunk_no = int(_chunk_no)
					cas = _cas
				}
			}
		}

		if slab_no >= 0 {
			slab_class._lastfree_slab = slab_no
		}
		slab_class.mu.Unlock()
	}

	if chunk_no > -1 {
		return &StoredItem{slab_class.slab_class_no, uint16(slab_no), uint16(chunk_no), cas, expires}
	}

	slab_class.mu.Lock()
	slab_class.stat_store_failed++
	slab_class.mu.Unlock()

	return nil
}

func (this *StoredItem) GetUsingLease(getBuffer func(int) []byte) ([]byte, func()) {

	slab_class := getSlabClass(int(this.slab_class_no))
	slabs := *(slab_class.slabsptr.Load())
	if int(this.slab_no) >= len(slabs) {
		return nil, nil
	}
	slab := slabs[this.slab_no]

	chunk := slab.GetChunkForReadC(this.chunk_no, this.CAS)
	if chunk == nil {
		return nil, nil
	}

	val := chunk.ReadValue()
	if len(val) < 4096 {
		buffer := getBuffer(len(val))
		copy(buffer[0:len(val)], val)
		chunk.Release()

		return buffer[0:len(val)], func() {}
	}
	
	return val, chunk.Release
}

func (this *StoredItem) GetUsingBuffer(getBuffer func(int) []byte) []byte {

	slab_class := getSlabClass(int(this.slab_class_no))
	slabs := *(slab_class.slabsptr.Load())
	if int(this.slab_no) >= len(slabs) {
		return nil
	}
	slab := slabs[this.slab_no]

	chunk := slab.GetChunkForReadC(this.chunk_no, this.CAS)
	if chunk == nil {
		return nil
	}

	val := chunk.ReadValue()
	buffer := getBuffer(len(val))
	copy(buffer[0:len(val)], val)
	chunk.Release()

	return buffer[0:len(val)]
}

func (this *StoredItem) Get() []byte {

	slab_class := getSlabClass(int(this.slab_class_no))
	slabs := *(slab_class.slabsptr.Load())
	if int(this.slab_no) >= len(slabs) {
		return nil
	}
	slab := slabs[this.slab_no]

	chunk := slab.GetChunkForReadC(this.chunk_no, this.CAS)
	if chunk == nil {
		return nil
	}

	val := chunk.ReadValue()
	val_copy := make([]byte, len(val))
	copy(val_copy, val)
	chunk.Release()

	return val_copy
}

func (this *StoredItem) Exists() bool {

	slab_class := getSlabClass(int(this.slab_class_no))
	slabs := *(slab_class.slabsptr.Load())
	if int(this.slab_no) >= len(slabs) {
		return false
	}
	slab := slabs[this.slab_no]

	if cas, exists := slab.ReadCAS(this.chunk_no); exists {
		if cas == this.CAS {
			return true
		}
	}

	return false
}

func (this *StoredItem) Delete() {

	slab_class := getSlabClass(int(this.slab_class_no))
	slabs := *(slab_class.slabsptr.Load())
	if int(this.slab_no) >= len(slabs) {
		return
	}
	slab := slabs[this.slab_no]

	slab.DeleteLiveChunk(this.chunk_no, this.CAS)
}

func (this *StoredItem) Touch___NoCasUpdate(expires uint32) bool {

	slab_class := getSlabClass(int(this.slab_class_no))
	slabs := *(slab_class.slabsptr.Load())
	if int(this.slab_no) >= len(slabs) {
		return false
	}
	slab := slabs[this.slab_no]

	return slab.Touch___NoCasUpdate(this.chunk_no, this.CAS, expires)
}

func (this *StoredItem) Touch(expires uint32) (bool, uint32) {

	slab_class := getSlabClass(int(this.slab_class_no))
	slabs := *(slab_class.slabsptr.Load())
	if int(this.slab_no) >= len(slabs) {
		return false, 0
	}
	slab := slabs[this.slab_no]

	return slab.Touch(this.chunk_no, this.CAS, expires)
}

func (this *StoredItem) Increment(by int64, expires uint32) (*StoredItem, []byte) {

	slab_class := getSlabClass(int(this.slab_class_no))
	slabs := *(slab_class.slabsptr.Load())
	if int(this.slab_no) >= len(slabs) { // hashmap could have reference to removed item and that item could previously reside in slab which also got removed
		return nil, nil
	}
	slab := slabs[this.slab_no]

	value, new_data, new_cas := slab.Increment(this.chunk_no, this.CAS, by, expires)
	if value == nil {
		return nil, nil
	}

	// length changed or chunk is being read: store first, delete the old copy only on success
	// if we can't store the new value - we keep the old one
	if new_data != nil {
		stored := Store(new_data, expires)
		if stored == nil {
			return nil, nil
		}
		slab.DeleteLiveChunk(this.chunk_no, this.CAS)
		return stored, value
	}

	// data updated in place, store new cas and expiration time
	this.CAS = new_cas
	this.Expires = expires
	return this, value
}

func (this *StoredItem) InSlabBetween(slab_class_no uint8, min, max uint16) bool {

	if this.slab_class_no != slab_class_no {
		return false
	}

	return this.slab_no >= min && this.slab_no <= max
}

func (this *StoredItem) GetSlabNo() uint16 {
	return this.slab_no
}

func (this *StoredItem) ReplaceCAS(oldCAS, newCAS uint32) bool {

	if this.CAS != oldCAS {
		return false
	}

	slab_class := getSlabClass(int(this.slab_class_no))
	slabs := *(slab_class.slabsptr.Load())
	if int(this.slab_no) >= len(slabs) {
		return false
	}
	slab := slabs[this.slab_no]

	return slab.ReplaceCAS(this.chunk_no, oldCAS, newCAS)
}
