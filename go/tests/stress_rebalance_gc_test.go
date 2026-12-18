//go:build test

package tests

// Stress tests for slab rebalancer and garbage collectors, using full stack (hashmap + slab)
//
//	TestStressRebalance      - items are not expiring, rebalancer is moving them and removing slabs all the time
//	TestStressGC             - most of items are expiring after 1-3s, no rebalancing until the end
//	TestStressRebalanceAndGC - both at once, so items are expiring and changing while they're being moved
//
// 64 goroutines are doing set/get/add/replace/delete/touch. Each goroutine has its own keys and remembers what should
// be stored, so every result is checked: whole value, byte by byte, and if the item should already be expired or not.
//
// In the background there are: fillers (they allocate slabs and leave them almost empty), hash GC, slab GC, rebalancer
// which moves everything it can, and integrity check which looks for double free and lost chunks.
//
// At the end: all items need to be correct, number of used chunks and hashmap entries needs to be the same as number of
// items (no leaks), and after deleting everything rebalancer needs to give the memory back.

import (
	"FlatDB/gocached/common"
	"FlatDB/gocached/ops"
	"FlatDB/gocached/slab"
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const st_goroutines = 64
const st_keys = 4000   // keys per goroutine
const st_keys_hot = 50 // half of operations are using only these keys, others have time to expire
const st_min_time = 9 * time.Second
const st_long_ttl = 3600

type stressMode struct {
	short_ttl int  // % of items which will expire in 1-3 seconds
	rebalance bool // run rebalancer all the time
}

func TestStressRebalance(t *testing.T) {
	runStress(t, stressMode{short_ttl: 0, rebalance: true})
}

func TestStressGC(t *testing.T) {
	runStress(t, stressMode{short_ttl: 80, rebalance: false})
}

func TestStressRebalanceAndGC(t *testing.T) {
	runStress(t, stressMode{short_ttl: 40, rebalance: true})
}

// what should be in the database
type stressItem struct {
	key     string
	stored  bool // false = never stored, or deleted
	version int
	size    int
	expires uint32
}

// value depends on the key and version, so we'll see if we got someone else's data, old version or overwritten chunk
func (this *stressItem) value(buf []byte) []byte {
	buf = append(buf[:0], this.key...)
	buf = append(buf, ':')
	buf = strconv.AppendInt(buf, int64(this.version), 10)
	buf = append(buf, '|')
	head := len(buf)
	for len(buf) < this.size {
		buf = append(buf, buf[:min(head, this.size-len(buf))]...)
	}
	return buf
}

func stNow() uint32 { return uint32(common.TSNow()) }

func stGet(key string) []byte {
	return ops.OpGetKey(key, func(n int) []byte { return make([]byte, n) })
}

// sizes are from 5 slab classes, rarely we store something big
func stSize(rnd *rand.Rand) int {
	if rnd.Intn(500) == 0 {
		return 5000 + rnd.Intn(20000)
	}
	return []int{20, 60, 150, 350, 900}[rnd.Intn(5)] + rnd.Intn(40)
}

var re_moved = regexp.MustCompile(`items moved:(\d+) expired:\d+ failed:(\d+)`)

// "95-98" = move items if less than 95% of space is used, until we reach 98%. So it's almost always moving something
func stRebalance() (moved, failed int) {
	for _, m := range re_moved.FindAllStringSubmatch(ops.OpRebalance("95-98"), -1) {
		_m, _ := strconv.Atoi(m[1])
		_f, _ := strconv.Atoi(m[2])
		moved, failed = moved+_m, failed+_f
	}
	return moved, failed
}

// each pass swaps hash maps and cleans one of them, so after 2 passes we have number of entries in both
var re_kept = regexp.MustCompile(`kept:(\d+)`)

func stHashmapEntries() int {
	entries := 0
	for i := 0; i < 2; i++ {
		for _, m := range re_kept.FindAllStringSubmatch(ops.RunHashGC(0), -1) {
			kept, _ := strconv.Atoi(m[1])
			entries += kept
		}
	}
	return entries
}

func runStress(t *testing.T, mode stressMode) {

	if testing.Short() {
		t.Skip("stress test, skipped with -short")
	}

	ops.OpFlush(false) // remove items from other tests

	batch := 20000
	if v, err := strconv.Atoi(os.Getenv("STRESS_BATCH")); err == nil && v > 0 {
		batch = v
	}

	var errors_count atomic.Int64
	fail := func(format string, args ...any) {
		if errors_count.Add(1) <= 20 {
			t.Errorf(format, args...)
		}
	}
	check_slabs := func() slab.SlabStats {
		stats := slab.CheckSlabs()
		for _, e := range stats.Errors {
			fail("BROKEN SLAB %s", e)
		}
		return stats
	}
	before := check_slabs()

	new_expires := func(rnd *rand.Rand) uint32 {
		if rnd.Intn(100) < mode.short_ttl {
			return stNow() + 1 + uint32(rnd.Intn(3))
		}
		return stNow() + st_long_ttl
	}

	// ---- background tasks
	stop := make(chan struct{})
	var bg sync.WaitGroup
	background := func(pause time.Duration, f func()) {
		bg.Add(1)
		go func() {
			defer bg.Done()
			for {
				select {
				case <-stop:
					return
				case <-time.After(pause):
					f()
				}
			}
		}()
	}

	var bg_hash_gc, bg_rebalance, bg_moved, bg_failed, bg_checks, bg_fillers, bg_peak int

	background(0, func() { ops.RunHashGC(1); bg_hash_gc++ })
	background(100*time.Millisecond, func() {
		bg_peak = max(bg_peak, check_slabs().Slabs)
		bg_checks++
	})
	if mode.rebalance {
		background(0, func() {
			moved, failed := stRebalance()
			bg_moved += moved
			bg_failed += failed
			bg_rebalance++
		})
	}

	// fill a lot of slabs, then delete items or let them expire. Items which were stored by goroutines in the meantime
	// are left in almost empty slabs
	filler_rnd := rand.New(rand.NewSource(1))
	background(0, func() {
		bg_fillers++
		size := []int{60, 150, 350, 900}[filler_rnd.Intn(4)]
		expires := new_expires(filler_rnd)
		for i := 0; i < 40000; i++ {
			if !ops.OpSetKey("st-filler-"+strconv.Itoa(i), make([]byte, size), expires) {
				fail("filler: cannot store")
			}
		}
		if expires > stNow()+600 {
			for i := 0; i < 40000; i++ {
				ops.OpDelete("st-filler-" + strconv.Itoa(i))
			}
		}
	})

	// ---- single batch
	items := make([][]stressItem, st_goroutines)
	for id := range items {
		items[id] = make([]stressItem, st_keys)
		for i := range items[id] {
			items[id][i].key = fmt.Sprintf("st-%d-%d", id, i)
		}
	}

	var stat_set, stat_get, stat_expired, stat_delete, stat_touch atomic.Int64

	// check result of an operation that needs the item to exist. TTL can end while the operation is running, then both
	// results are fine, so we're comparing with time from before and after the operation
	check_exists := func(op string, item *stressItem, exists bool, before, after uint32) {
		if exists && (!item.stored || before > item.expires) {
			fail("%s %s: item shouldn't exist (stored:%v, expires:%d, now:%d)", op, item.key, item.stored, item.expires, before)
		}
		if !exists && item.stored {
			stat_expired.Add(1)
		}
		if !exists && item.stored && after <= item.expires {
			fail("%s %s: ITEM LOST (version:%d, size:%d, expires:%d, now:%d)", op, item.key, item.version, item.size, item.expires, after)
		}
	}

	check_value := func(item *stressItem, buf []byte) bool {
		before := stNow()
		v := stGet(item.key)
		after := stNow()
		check_exists("get", item, v != nil, before, after)
		if v != nil && item.stored && !bytes.Equal(v, item.value(buf)) {
			fail("get %s: WRONG DATA, version %d, got %.60q", item.key, item.version, v)
		}
		return v != nil
	}

	worker := func(id int, rnd *rand.Rand) {

		buf := make([]byte, 0, 32*1024)
		sets, gets, deletes, touches := int64(0), int64(0), int64(0), int64(0)

		for i := 0; i < batch; i++ {

			key_no := rnd.Intn(st_keys)
			if rnd.Intn(2) == 0 {
				key_no = rnd.Intn(st_keys_hot)
			}
			item := &items[id][key_no]
			next := *item
			next.version++
			next.size = stSize(rnd)
			next.expires = new_expires(rnd)
			next.stored = true

			switch op := rnd.Intn(100); {
			case op < 55:
				check_value(item, buf)
				gets++

			case op < 75:
				if ops.OpSetKey(item.key, next.value(buf), next.expires) {
					*item = next
				} else {
					fail("set %s: failed", item.key)
				}
				sets++

			case op < 81:
				// only if it doesn't exist
				before := stNow()
				added := ops.OpAddKey(item.key, next.value(buf), next.expires)
				check_exists("add", item, !added, before, stNow())
				if added {
					*item = next
				}
				sets++

			case op < 87:
				// only if it exists
				before := stNow()
				replaced := ops.OpReplaceKey(item.key, next.value(buf), next.expires)
				check_exists("replace", item, replaced, before, stNow())
				if replaced {
					*item = next
				}
				sets++

			case op < 94:
				// change TTL in both directions, data needs to stay the same
				before := stNow()
				touched := ops.OpTouch(item.key, next.expires, nil)
				check_exists("touch", item, touched, before, stNow())
				if touched {
					item.expires = next.expires
				}
				touches++

			default:
				before := stNow()
				deleted := ops.OpDelete(item.key)
				check_exists("delete", item, deleted, before, stNow())
				item.stored = false
				if stGet(item.key) != nil {
					fail("delete %s: still exists", item.key)
				}
				deletes++
			}
		}

		stat_set.Add(sets)
		stat_get.Add(gets)
		stat_delete.Add(deletes)
		stat_touch.Add(touches)
	}

	// ---- run batches in all goroutines until we reach the time limit
	start := time.Now()
	rounds := 0
	for time.Since(start) < st_min_time {
		rounds++
		var wg sync.WaitGroup
		for id := 0; id < st_goroutines; id++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				worker(id, rand.New(rand.NewSource(int64(rounds*1000+id))))
			}(id)
		}
		wg.Wait()
		stats := slab.CheckSlabs()
		t.Logf("round %2d  %5.1fs  slabs: %d, used chunks: %d, errors: %d",
			rounds, time.Since(start).Seconds(), stats.Slabs, stats.Used, errors_count.Load())
	}
	took := time.Since(start)
	expired := stat_expired.Load()
	close(stop)
	bg.Wait()

	// ---- check everything, returns number of items which are left
	check_all := func() int {
		live := 0
		buf := make([]byte, 0, 32*1024)
		for id := range items {
			for i := range items[id] {
				if check_value(&items[id][i], buf) {
					live++
				}
			}
		}
		return live
	}

	// wait for GC, only items without short TTL should be left - in slabs and in hashmap
	wait_for_gc := func(name string, live int) {
		used, entries := 0, 0
		waiting := time.Now()
		for time.Since(waiting) < 20*time.Second {
			used = check_slabs().Used - before.Used
			entries = stHashmapEntries()
			if used == live && entries == live {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Logf("%s: items: %d, used chunks: %d, hashmap entries: %d, GC finished after %.1fs",
			name, live, used, entries, time.Since(waiting).Seconds())
		if used != live {
			fail("%s: CHUNKS LEAKED, %d items, but %d chunks are used (deleted, but waiting for TTL: %d)",
				name, live, used, check_slabs().Stuck)
		}
		if entries != live {
			fail("%s: HASHMAP ENTRIES LEAKED, %d items, but %d entries", name, live, entries)
		}
	}

	time.Sleep(5 * time.Second) // longest short TTL is 3s
	live := check_all()
	wait_for_gc("after test", live)

	// move what's left, then check if nothing was lost
	slabs_before := check_slabs().Slabs
	settle := func() int {
		moved := 0
		for i := 0; i < 50; i++ {
			slabs := check_slabs().Slabs
			m, f := stRebalance()
			moved += m
			bg_failed += f
			if slabs == check_slabs().Slabs {
				break
			}
		}
		return moved
	}
	moved := settle()
	if l := check_all(); l != live {
		fail("rebalancing changed number of items from %d to %d", live, l)
	}
	t.Logf("rebalance: slabs %d -> %d, moved: %d", slabs_before, check_slabs().Slabs, moved)
	wait_for_gc("after rebalance", live)

	// delete everything, memory should be released
	for id := range items {
		for i := range items[id] {
			ops.OpDelete(items[id][i].key)
		}
	}
	wait_for_gc("after delete", 0)
	settle()
	after := check_slabs()
	t.Logf("empty: slabs: %d, peak during test: %d", after.Slabs, bg_peak)
	if after.Slabs > 3*17 || after.Slabs >= bg_peak {
		fail("memory wasn't released, %d slabs left, peak: %d", after.Slabs, bg_peak)
	}

	total := stat_set.Load() + stat_get.Load() + stat_delete.Load() + stat_touch.Load()
	t.Logf("goroutines: %d, rounds: %d, batch: %d, time: %.1fs, %.2fM ops/s",
		st_goroutines, rounds, batch, took.Seconds(), float64(total)/took.Seconds()/1e6)
	t.Logf("set/add/replace: %d, get: %d, delete: %d, touch: %d, expired items found: %d",
		stat_set.Load(), stat_get.Load(), stat_delete.Load(), stat_touch.Load(), expired)
	t.Logf("background: rebalances: %d, items moved: %d, move failed: %d, hash GC passes: %d, integrity checks: %d, fillers: %d",
		bg_rebalance, bg_moved, bg_failed, bg_hash_gc, bg_checks, bg_fillers)
	t.Logf("slabs removed: %d MB, interrupted: %d", after.Freed-before.Freed, after.Interrupted-before.Interrupted)
	t.Logf("errors: %d", errors_count.Load())

	if bg_failed > 0 {
		fail("rebalancer couldn't move %d items", bg_failed)
	}
	if mode.short_ttl > 0 && expired == 0 {
		t.Log("WARNING: no expired items found, so expiration wasn't tested")
	}
	if mode.rebalance && bg_moved == 0 {
		t.Log("WARNING: rebalancer didn't move anything, so moving wasn't tested")
	}
}
