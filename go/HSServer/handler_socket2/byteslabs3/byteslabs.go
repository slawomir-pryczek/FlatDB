// Package byteslabs3 is a lock-free page pool with a tiny per-owner allocator.
//
// An Allocator holds pages of one shard at a time, so one uint64 describes
// everything it owns. An allocation that does not fit in the current tail
// checks out its own pages; what is left of them becomes the new tail if it is
// longer than the old one, and later allocations are carved from it. A page
// whose tail was used is "fragmented" and stays checked out until Release. All
// other pages go back to the pool as soon as their token is freed.
//
// adds ReleaseWarm(), which keeps one 64 KB page warm for the next request.
package byteslabs3

import (
	"math/bits"
	"sync/atomic"
)

const (
	numShards     = 8
	pagesPerShard = 64 // must stay 64: one bit per page in a uint64
	pageSize      = 64 * 1024
	shardBytes    = pagesPerShard * pageSize
	// MaxPooled is the largest request served from the pool.
	MaxPooled = shardBytes
)

type shard struct {
	used                       atomic.Uint64 // bit i set = page i checked out
	checkouts, returns, spills atomic.Uint64 // same cache line as used on purpose
	_                          [32]byte
	mem                        []byte
	_                          [40]byte
	// gen counts the checkouts of each page. Only the page's owner touches it,
	// and ownership changes through used, so it needs no atomics.
	gen [pagesPerShard]uint32
}

// Compile-time checks: a bad value makes the constant negative, which does not
// convert to uint.
const (
	_ = uint(-(pagesPerShard ^ 64))  // pagesPerShard must be 64
	_ = uint(1<<16 - 1 - numShards)  // Token has 16 bits for the shard
	_ = uint(1<<32 - 1 - shardBytes) // offsets in a shard are uint32
)

var (
	shards    [numShards]shard
	nextShard atomic.Uint32
	statOOM   atomic.Uint64
)

func init() {
	for i := range shards {
		shards[i].mem = make([]byte, shardBytes)
	}
}

// findRun returns the mask of the lowest run of k free pages, or 0.
func findRun(used uint64, k int) uint64 {
	m := ^used
	for have := 1; have < k && m != 0; {
		step := min(have, k-have)
		m &= m >> uint(step)
		have += step
	}
	if m == 0 {
		return 0
	}
	return (^uint64(0) >> uint(64-k)) << uint(bits.TrailingZeros64(m))
}

// Token frees one allocation: page gen<<32 | shard<<16 |
// pages<<8 | first page. Token(0) =
// nothing to free early (a piece of a tail, or heap memory); Free ignores it.
type Token uint64

// Allocator is owned by one goroutine at a time. The zero value is ready to
// use. It must not be copied after first use. Memory is NOT zeroed.
type Allocator struct {
	_         noCopy
	used      uint64 // pages of the shard owned by this Allocator
	frag      uint64 // owned pages that also hold tail pieces
	tail, end uint32 // free bytes shard.mem[tail:end], always within one page
	shard     uint32 // shard+1, 0 = not chosen yet; fixed while used != 0
}

type noCopy struct{}

func (*noCopy) Lock()   {}
func (*noCopy) Unlock() {}

// MakeAllocator returns a heap-allocated Allocator.
func MakeAllocator() *Allocator { return &Allocator{} }

// Allocate returns a slice with len 0 and cap size, valid until Free of its
// token or Release, whichever comes first.
func (a *Allocator) Allocate(size int) ([]byte, Token) {
	if size <= 0 {
		return nil, 0
	}
	if st := a.tail; uint(size) <= uint(a.end-st) {
		a.tail += uint32(size)
		a.frag |= 1 << (st / pageSize % 64)
		return shards[a.shard-1].mem[st : st : int(st)+size], 0
	}
	if size <= MaxPooled {
		k := (size + pageSize - 1) / pageSize
		if m := a.checkout(k); m != 0 {
			page := bits.TrailingZeros64(m)
			st := page * pageSize
			end := st + k*pageSize
			if end-st-size > int(a.end-a.tail) {
				a.tail, a.end = uint32(st+size), uint32(end)
			}
			sh := &shards[a.shard-1]
			return sh.mem[st : st : st+size],
				Token(sh.gen[page])<<32 | Token(a.shard)<<16 | Token(k)<<8 | Token(page)
		}
	}
	statOOM.Add(1)
	return make([]byte, 0, size), 0
}

// checkout takes k contiguous pages and returns their mask, or 0. Other shards
// are tried only while the Allocator owns nothing.
func (a *Allocator) checkout(k int) uint64 {
	if a.shard == 0 {
		a.shard = nextShard.Add(1)%numShards + 1
	}
	for range numShards {
		sh := &shards[a.shard-1]
		for {
			old := sh.used.Load()
			m := findRun(old, k)
			if m == 0 {
				break
			}
			if !sh.used.CompareAndSwap(old, old|m) {
				continue
			}
			sh.checkouts.Add(uint64(k))
			if a.used != 0 {
				sh.spills.Add(1)
			}
			a.used |= m
			for i := bits.TrailingZeros64(m); k > 0; k-- { // old tokens die here
				sh.gen[i&63]++
				i++
			}
			return m
		}
		if a.used != 0 {
			break
		}
		a.shard = a.shard%numShards + 1
	}
	return 0
}

// Free frees one allocation early; fragmented pages stay until Release.
// Repeated frees and tokens from before a Release are ignored: a page gets a
// new gen each time it is checked out.
func (a *Allocator) Free(tok Token) {
	if tok == 0 {
		return
	}
	k := uint(tok >> 8 & 0xff)
	m := ^uint64(0) >> (64 - k) << (tok & 63)
	if uint32(tok>>16&0xffff) != a.shard || m&a.used != m || shards[a.shard-1].gen[tok&63] != uint32(tok>>32) {
		return // already freed
	}
	m &^= a.frag
	if a.tail < a.end && m>>(a.tail/pageSize)&1 != 0 {
		a.tail, a.end = 0, 0 // the page is leaving, its tail must not be used
	}
	a.giveBack(m)
}

// ReleaseWarm reclaims everything except one 64 KB page kept warm for the next
// request (ideal for HSParams on persistent connections). Outstanding tokens
// become no-ops.
func (a *Allocator) ReleaseWarm() {
	if a.used == 0 {
		return
	}
	keep := bits.TrailingZeros64(a.used)
	km := uint64(1) << uint(keep)
	if rest := a.used &^ km; rest != 0 {
		a.giveBack(rest)
	}
	shards[a.shard-1].gen[keep]++
	a.frag = 0
	st := uint32(keep * pageSize)
	a.tail, a.end = st, st+pageSize
}

// Release returns everything to the pool. The Allocator can be reused.
func (a *Allocator) Release() {
	a.giveBack(a.used)
	a.frag, a.tail, a.end = 0, 0, 0
}

func (a *Allocator) giveBack(m uint64) {
	if m == 0 {
		return
	}
	a.used &^= m
	sh := &shards[a.shard-1]
	sh.used.And(^m)
	sh.returns.Add(uint64(bits.OnesCount64(m)))
}

// Stats is a snapshot of pool counters.
type Stats struct {
	PagesTotal, PagesInUse   int
	Checkouts, Returns       uint64 // in pages
	OOMFallbacks, Spillovers uint64
}

// GetStats returns pool statistics.
func GetStats() Stats {
	st := Stats{PagesTotal: numShards * pagesPerShard, OOMFallbacks: statOOM.Load()}
	for i := range shards {
		sh := &shards[i]
		st.PagesInUse += bits.OnesCount64(sh.used.Load())
		st.Checkouts += sh.checkouts.Load()
		st.Returns += sh.returns.Load()
		st.Spillovers += sh.spills.Load()
	}
	return st
}
