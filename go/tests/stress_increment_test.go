//go:build test

package tests

import (
	"FlatDB/gocached/common"
	"FlatDB/gocached/ops"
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

// Stress test for increments, using full stack (hashmap + slab)
//
// 64 goroutines are doing increments and reads, then sum of all counters in the database is compared with the number
// which was calculated by the test. Goroutines are updating this number once per batch.
//
// The test also checks that GC and rebalancer won't break the counters, as these are running in the background:
//   - hash GC: all the time. Counters have TTL both below and over 600s, because over 600s hash GC is also checking if
//     the chunk still exists, and removes the entry if not
//   - slab GC: started by the server code, removes expired items
//   - rebalancer: we add a lot of items and delete them, so slabs are almost empty. Then it moves counters to other slabs
//     and removes the empty ones. "items moved" in results shows how many items were moved
//
// GC and rebalancer have their own, much heavier tests in stress_rebalance_gc_test.go

const stress_goroutines = 64
const stress_min_time = 9 * time.Second

// operations per goroutine in a single batch, can be lowered for -race
func stressBatch() int {
	if v, err := strconv.Atoi(os.Getenv("STRESS_BATCH")); err == nil && v > 0 {
		return v
	}
	return 100000
}

type stressCounter struct {
	key      string
	kind     int
	initial  int64
	expected atomic.Int64 // same as total, but for a single counter
}

const (
	kind_hot     = iota // one key, every goroutine increments it, value can only grow
	kind_spread         // 64 keys, increments only
	kind_zero           // goes around 0, so sign and length are changing all the time
	kind_class          // goes around 99999999 <-> 100000000, so it moves between slab classes
	kind_private        // one key per goroutine, every result needs to be exact
)

func stressGet(key string) (int64, bool) {
	v := ops.OpGetKey(key, func(n int) []byte { return make([]byte, n) })
	i, err := strconv.ParseInt(string(v), 10, 64)
	return i, v != nil && err == nil
}

func stressAdd(key string, by int64, expires *uint32) (int64, bool) {
	increment := by >= 0
	if !increment {
		by = -by
	}
	v := ops.OpArithmetics(key, strconv.AppendInt(nil, by, 10), increment, expires)
	i, err := strconv.ParseInt(string(v), 10, 64)
	return i, v != nil && err == nil
}

func TestStressIncrement(t *testing.T) {

	if testing.Short() {
		t.Skip("stress test, skipped with -short")
	}

	ops.OpFlush(false) // remove items from other tests

	exp := func(ttl int) uint32 { return uint32(common.TSNow() + ttl) }

	var errors_count atomic.Int64
	fail := func(format string, args ...any) {
		if errors_count.Add(1) <= 20 {
			t.Errorf(format, args...)
		}
	}

	// ---- create counters
	counters := []*stressCounter{}
	groups := make([][]*stressCounter, 5)
	create := func(kind, count int, initial int64) {
		for i := 0; i < count; i++ {
			c := &stressCounter{key: fmt.Sprintf("stress-%d-%d", kind, i), kind: kind, initial: initial}
			c.expected.Store(initial)
			if !ops.OpSetKey(c.key, strconv.AppendInt(nil, initial, 10), exp(3600)) {
				t.Fatal("cannot create counter", c.key)
			}
			counters = append(counters, c)
			groups[kind] = append(groups[kind], c)
		}
	}
	create(kind_hot, 1, 0)
	create(kind_spread, 64, 0)
	create(kind_zero, 16, 0)
	create(kind_class, 16, 99999999)
	create(kind_private, stress_goroutines, 0)

	// THE counter - indicates the correct result, updated once per batch
	var total atomic.Int64
	for _, c := range counters {
		total.Add(c.initial)
	}

	items_start, _ := ops.CountItems()
	t.Logf("counters: %d, items in db: %d", len(counters), items_start)

	// ---- background: hash GC + rebalancer, they're moving our counters around
	stop := make(chan struct{})
	stopped := func() bool {
		select {
		case <-stop:
			return true
		default:
			return false
		}
	}
	var bg sync.WaitGroup
	var bg_gc, bg_rebalance, bg_moved, bg_move_failed int

	bg.Add(2)
	go func() {
		defer bg.Done()
		for !stopped() {
			ops.RunHashGC(1)
			bg_gc++
		}
	}()
	go func() {
		defer bg.Done()
		re := regexp.MustCompile(`items moved:(\d+) expired:\d+ failed:(\d+)`)
		for !stopped() {
			// allocate slabs then make them almost empty, so rebalancer has something to remove
			for _, filler := range []string{"1234", "123456789"} {
				for i := 0; i < 250000; i++ {
					ops.OpSetKey("filler-"+strconv.Itoa(i), []byte(filler), exp(3600))
				}
				for i := 0; i < 250000; i++ {
					ops.OpDelete("filler-" + strconv.Itoa(i))
				}
				for _, m := range re.FindAllStringSubmatch(ops.OpRebalance(""), -1) {
					moved, _ := strconv.Atoi(m[1])
					failed, _ := strconv.Atoi(m[2])
					bg_moved += moved
					bg_move_failed += failed
				}
				bg_rebalance++
			}
		}
	}()

	// ---- single batch
	var stat_inc, stat_read, stat_readd atomic.Int64
	private := make([]int64, stress_goroutines)
	hot_seen := make([]int64, stress_goroutines)
	batch := stressBatch()

	worker := func(id int, rnd *rand.Rand) {

		sum, incs, reads, readds := int64(0), int64(0), int64(0), int64(0)
		per_counter := map[*stressCounter]int64{}

		add := func(c *stressCounter, by int64) (int64, bool) {
			// sometimes change TTL, below and over the 600s limit which is used in hash GC
			var expires *uint32
			switch rnd.Intn(8) {
			case 0:
				e := exp(300)
				expires = &e
			case 1:
				e := exp(3600)
				expires = &e
			}

			v, ok := stressAdd(c.key, by, expires)
			incs++
			if !ok {
				fail("%s: increment by %d failed", c.key, by)
				return 0, false
			}
			sum += by
			per_counter[c] += by
			return v, true
		}

		for i := 0; i < batch; i++ {

			c := groups[rnd.Intn(len(groups))]
			switch kind := c[0].kind; kind {

			case kind_hot:
				v, ok := int64(0), false
				if rnd.Intn(2) == 0 {
					v, ok = add(c[0], 1)
					if ok && v <= hot_seen[id] {
						fail("hot counter: increment returned %d, already seen %d", v, hot_seen[id])
					}
				} else {
					v, ok = stressGet(c[0].key)
					reads++
					if !ok || v < hot_seen[id] {
						fail("hot counter: went back %d -> %d (ok:%v)", hot_seen[id], v, ok)
					}
				}
				if ok {
					hot_seen[id] = v
				}

			case kind_spread, kind_zero, kind_class:
				cc := c[rnd.Intn(len(c))]
				if rnd.Intn(2) == 0 {
					if _, ok := stressGet(cc.key); !ok {
						fail("%s: read failed", cc.key)
					}
					reads++
					continue
				}

				by := int64(rnd.Intn(15) + 1)
				add(cc, by)
				if kind != kind_spread {
					// go back, so the value stays near the point where length is changing
					add(cc, -by)
					i++
				}

			case kind_private:
				cc := c[id]
				switch op := rnd.Intn(100); {
				case op == 0:
					// delete + add again, stale hashmap entry can't come back
					if !ops.OpDelete(cc.key) {
						fail("%s: delete failed", cc.key)
					}
					if v, ok := stressGet(cc.key); ok {
						fail("%s: deleted, but still returns %d", cc.key, v)
					}
					if ops.OpArithmetics(cc.key, []byte("1"), true, nil) != nil {
						fail("%s: deleted, but can be incremented", cc.key)
					}
					if !ops.OpAddKey(cc.key, strconv.AppendInt(nil, private[id], 10), exp(3600)) {
						fail("%s: add after delete failed", cc.key)
					}
					readds++
				case op < 50:
					if v, ok := stressGet(cc.key); !ok || v != private[id] {
						fail("%s: read %d, expected %d (ok:%v)", cc.key, v, private[id], ok)
					}
					reads++
				default:
					by := int64(rnd.Intn(2001) - 1000)
					if v, ok := add(cc, by); ok {
						private[id] += by
						if v != private[id] {
							fail("%s: increment returned %d, expected %d", cc.key, v, private[id])
						}
					}
				}
			}
		}

		// batch finished, update totals once
		total.Add(sum)
		for c, v := range per_counter {
			c.expected.Add(v)
		}
		stat_inc.Add(incs)
		stat_read.Add(reads)
		stat_readd.Add(readds)
	}

	// ---- run batches in all goroutines until we reach the time limit
	start := time.Now()
	rounds := 0
	for time.Since(start) < stress_min_time {
		rounds++

		var wg sync.WaitGroup
		for id := 0; id < stress_goroutines; id++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				worker(id, rand.New(rand.NewSource(int64(rounds*1000+id))))
			}(id)
		}
		wg.Wait()

		// all workers finished, so counters need to match now (GC and rebalancer are still running)
		in_db := int64(0)
		for _, c := range counters {
			v, ok := stressGet(c.key)
			if !ok || v != c.expected.Load() {
				fail("round %d, %s: is %d, expected %d (ok:%v)", rounds, c.key, v, c.expected.Load(), ok)
			}
			in_db += v
		}
		if in_db != total.Load() {
			fail("round %d: TOTAL MISMATCH, slabs: %d, expected: %d", rounds, in_db, total.Load())
		}
		live, entries := ops.CountItems()
		t.Logf("round %2d  %5.1fs  expected: %d  slabs: %d  diff: %d  items: %d (hashmap entries: %d)",
			rounds, time.Since(start).Seconds(), total.Load(), in_db, in_db-total.Load(), live, entries)
	}
	took := time.Since(start)
	close(stop)
	bg.Wait()

	// fillers are deleted now, so only the items we started with should be left
	items_end, entries_end := ops.CountItems()
	if items_end != items_start {
		fail("number of items is %d, expected %d", items_end, items_start)
	}

	ops_total := stat_inc.Load() + stat_read.Load()
	t.Logf("goroutines: %d, rounds: %d, batch: %d, time: %.1fs", stress_goroutines, rounds, batch, took.Seconds())
	t.Logf("increments: %d, reads: %d, delete+add: %d, %.2fM ops/s",
		stat_inc.Load(), stat_read.Load(), stat_readd.Load(), float64(ops_total)/took.Seconds()/1e6)
	t.Logf("background: hash GC passes: %d, rebalances: %d, items moved: %d, move failed: %d",
		bg_gc, bg_rebalance, bg_moved, bg_move_failed)
	t.Logf("items at the end: %d, expected: %d (hashmap entries: %d)", items_end, items_start, entries_end)
	t.Logf("errors: %d", errors_count.Load())

	if bg_moved == 0 {
		t.Log("WARNING: rebalancer didn't move anything, so moving wasn't tested")
	}
}
