package tools

import (
	"sync/atomic"
	"time"
)

// padding, so we're not sharing CPU cache line with something that's written all the time
type paddedTime struct {
	time.Time
	_ [40]byte
}

var now_cached struct {
	_ [64]byte
	atomic.Pointer[paddedTime]
	_ [64]byte
}

func init() {

	update := func() {
		// needs to be new variable each time, others can be reading the old one
		now_cached.Store(&paddedTime{Time: time.Now()})
	}

	update()
	go func() {
		for {
			time.Sleep(100 * time.Millisecond)
			update()
		}
	}()
}

// Now is fast, low resolution time.Now(), updated every 100ms. It has monotonic clock too, so Sub and comparing is
// safe when system time is changed. It can be late (by 100ms, more if CPU is overloaded) but it's never ahead
func NowLow() time.Time {
	return now_cached.Load().Time
}
